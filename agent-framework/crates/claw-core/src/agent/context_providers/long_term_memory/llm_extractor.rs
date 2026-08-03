//! [`LlmExtractor`] — an [`Extractor`] backed by [`ClawApiAsync`].
//!
//! It asks the model to read a conversation transcript and return a JSON array of
//! durable facts. Like the conversation provider's LLM compactor, it lives in
//! `claw_core` (the agent wiring layer) rather than `claw-memory`, because the
//! [`Extractor`] seam stays free of any LLM dependency; the concrete extractor is
//! injected into the long-term memory provider.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{json, Value};

use claw_api::{ChatRequest, ClawApiAsync};
use claw_interface::{Cancel, ClawHttp, ClawTimer};
use claw_memory::MemoryId;
use tracing::Instrument as _;

use super::super::async_llm::SharedAsyncLlm;
use crate::config::{ApiPurpose, SharedApiManager};

use super::extraction::{
    ExtractError, ExtractFuture, ExtractedItem, ExtractionInput, Extractor, MemoryOp,
    MemorySnapshot,
};

/// System prompt steering the extraction. Asks the model to reconcile memory
/// against the conversation and reply with ONLY a JSON array of ops.
const EXTRACT_SYSTEM_PROMPT: &str = prompt!("memory/long_term_extraction_system.md");

/// Header prefacing the current-memory listing handed to the model.
const EXTRACT_MEMORY_HEADER: &str = "CURRENT MEMORY:";

/// Header prefacing the transcript handed to the model.
const EXTRACT_TRANSCRIPT_HEADER: &str = "CONVERSATION:";

/// An [`Extractor`] that distills facts via the LLM client.
///
/// Owns its own async LLM client. The extractor is shared across agents as an
/// `Arc<dyn Extractor>`, while [`ClawApiAsync::chat`] needs `&mut self`, so
/// calls borrow the client exclusively without holding a mutex while the future
/// is running.
pub(super) struct LlmExtractor<H: ClawHttp, Timer: ClawTimer> {
    api: SharedAsyncLlm<H, Timer>,
    /// Shared per-usage config; the extraction config is applied at the start of
    /// each extraction call.
    api_manager: SharedApiManager,
}

impl<H: ClawHttp + Default + 'static, Timer: ClawTimer + Default + 'static> LlmExtractor<H, Timer> {
    /// Build an extractor with its own unconfigured LLM client.
    fn new(api_manager: SharedApiManager) -> Self {
        Self {
            api: SharedAsyncLlm::new(ClawApiAsync::new(H::default(), Timer::default())),
            api_manager,
        }
    }

    /// A ready-to-inject [`Extractor`] using `api_manager`.
    pub(super) fn shared(api_manager: SharedApiManager) -> Arc<dyn Extractor> {
        Arc::new(Self::new(api_manager))
    }
}

impl<H: ClawHttp, Timer: ClawTimer> Extractor for LlmExtractor<H, Timer> {
    fn extract<'a>(&'a self, input: ExtractionInput<'a>) -> ExtractFuture<'a> {
        Box::pin(async move {
            let prompt = format!(
                "{EXTRACT_MEMORY_HEADER}\n{}\n\n{EXTRACT_TRANSCRIPT_HEADER}\n{}",
                render_existing(input.existing),
                input.transcript
            );
            let messages = json!([{ "role": "user", "content": prompt }]);

            // Extraction is not tied to the active iteration's interrupt flag,
            // so it uses its own (never-set) abort flag.
            let abort = AtomicBool::new(false);
            let request = ChatRequest::new(EXTRACT_SYSTEM_PROMPT, &messages);
            let max_attempts = u64::from(request.retry.max_retries).saturating_add(1);
            let chat_span =
                tracing::info_span!("api.chat", purpose = "memory_extraction", max_attempts,);
            let response = async {
                let mut lease = self.api.lease().await?;
                let api = lease.api_mut()?;
                // Apply this operation's config from the manager (its explicit
                // binding, else the default). None / invalid keeps the current one.
                if let Some(config) = self
                    .api_manager
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get_api(ApiPurpose::Memory)
                {
                    let _ = api.set_config(config);
                }
                api.chat(&request, Cancel::new(&abort)).await
            }
            .instrument(chat_span)
            .await
            .map_err(ExtractError::from)?;

            let Some(text) = response.text else {
                return Err(ExtractError::EmptyOutput);
            };
            if text.trim().is_empty() {
                return Err(ExtractError::EmptyOutput);
            }
            Ok(parse_ops(&text))
        })
    }
}

/// Render the current memory as an `id: content [tags]` listing for the prompt,
/// or `(none)` when empty.
fn render_existing(existing: &[MemorySnapshot]) -> String {
    if existing.is_empty() {
        return "(none)".to_string();
    }
    existing
        .iter()
        .map(|item| {
            if item.tags.is_empty() {
                format!("{}: {}", item.id, item.content)
            } else {
                format!("{}: {} [{}]", item.id, item.content, item.tags.join(", "))
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Parse the model's reply into ops, tolerating prose around the JSON array.
///
/// Best-effort: a reply with no parseable array yields no ops, and malformed
/// individual entries are skipped rather than failing the whole batch.
fn parse_ops(text: &str) -> Vec<MemoryOp> {
    let Some(array) = extract_json_array(text) else {
        return Vec::new();
    };
    // Deserialize one entry at a time so a single malformed object is dropped
    // without discarding the valid ops around it.
    array
        .into_iter()
        .filter_map(|entry| serde_json::from_value::<RawOp>(entry).ok()?.into_op())
        .collect()
}

/// A single op as the model spells it, tagged by the `op` field.
///
/// Deserialization enforces the structural contract (object shape, field types,
/// required `content`/`id`); the [`RawOp::into_op`] conversion applies the value
/// rules (trimming, non-empty content/id, dropping blank tags). Unknown fields
/// are ignored, so an irrelevant field on one variant never rejects the entry.
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum RawOp {
    /// Store a newly-distilled fact.
    Add {
        content: String,
        #[serde(default)]
        tags: Vec<String>,
        #[serde(default)]
        keywords: Vec<String>,
    },
    /// Replace the cited fact's content/labels.
    Replace {
        id: String,
        content: String,
        #[serde(default)]
        tags: Vec<String>,
        #[serde(default)]
        keywords: Vec<String>,
    },
    /// Remove the cited fact.
    Forget { id: String },
}

impl RawOp {
    /// Apply the value rules, yielding `None` when they are not met (blank
    /// `content`/`id`), so the caller drops just this entry.
    fn into_op(self) -> Option<MemoryOp> {
        match self {
            RawOp::Add {
                content,
                tags,
                keywords,
            } => Some(MemoryOp::Add(clean_item(content, tags, keywords)?)),
            RawOp::Replace {
                id,
                content,
                tags,
                keywords,
            } => Some(MemoryOp::Replace {
                id: clean_id(id)?,
                item: clean_item(content, tags, keywords)?,
            }),
            RawOp::Forget { id } => Some(MemoryOp::Forget {
                id: clean_id(id)?,
            }),
        }
    }
}

/// Build an [`ExtractedItem`], or `None` when `content` is blank once trimmed.
fn clean_item(content: String, tags: Vec<String>, keywords: Vec<String>) -> Option<ExtractedItem> {
    let content = content.trim();
    if content.is_empty() {
        return None;
    }
    Some(ExtractedItem {
        content: content.to_string(),
        tags: clean_strings(tags),
        keywords: clean_strings(keywords),
    })
}

/// Trim each string and drop the blanks.
fn clean_strings(values: Vec<String>) -> Vec<String> {
    values
        .into_iter()
        .filter_map(|value| {
            let trimmed = value.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        })
        .collect()
}

/// Read a non-empty (trimmed) id as a [`MemoryId`], or `None`.
fn clean_id(id: String) -> Option<MemoryId> {
    let id = id.trim();
    (!id.is_empty()).then(|| MemoryId::from(id))
}

/// Pull the first top-level JSON array out of `text` (the model may wrap it in
/// prose or a code fence), lowercasing each entry's `op` tag so the tagged
/// [`RawOp`] match stays case-insensitive. Returns its elements, or `None` if
/// none parses.
fn extract_json_array(text: &str) -> Option<Vec<Value>> {
    let start = text.find('[')?;
    let end = text.rfind(']')?;
    let slice = text.get(start..=end)?;
    serde_json::from_str::<Value>(slice)
        .ok()
        .and_then(|value| match value {
            Value::Array(mut items) => {
                for item in &mut items {
                    normalize_op_tag(item);
                }
                Some(items)
            }
            _ => None,
        })
}

/// Lowercase the `op` tag in place when present as a string, so `RawOp`'s
/// lowercase-only variant tags still accept `Add`/`FORGET`/etc.
fn normalize_op_tag(entry: &mut Value) {
    let Some(op) = entry.get_mut("op") else {
        return;
    };
    if let Some(text) = op.as_str() {
        let lowered = text.to_ascii_lowercase();
        *op = Value::String(lowered);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(content: &str, tags: &[&str], keywords: &[&str]) -> ExtractedItem {
        ExtractedItem {
            content: content.to_string(),
            tags: tags.iter().map(|t| t.to_string()).collect(),
            keywords: keywords.iter().map(|k| k.to_string()).collect(),
        }
    }

    #[test]
    fn parses_each_op_kind() {
        let text = r#"[
            {"op": "add", "content": "likes tea", "tags": ["pref"], "keywords": ["tea"]},
            {"op": "replace", "id": "m1", "content": "prefers coffee"},
            {"op": "forget", "id": "m2"}
        ]"#;
        assert_eq!(
            parse_ops(text),
            vec![
                MemoryOp::Add(item("likes tea", &["pref"], &["tea"])),
                MemoryOp::Replace {
                    id: MemoryId::from("m1"),
                    item: item("prefers coffee", &[], &[]),
                },
                MemoryOp::Forget {
                    id: MemoryId::from("m2"),
                },
            ]
        );
    }

    #[test]
    fn op_tag_is_case_insensitive() {
        let text = r#"[{"op": "ADD", "content": "x"}, {"op": "ForGet", "id": "m1"}]"#;
        assert_eq!(
            parse_ops(text),
            vec![
                MemoryOp::Add(item("x", &[], &[])),
                MemoryOp::Forget {
                    id: MemoryId::from("m1"),
                },
            ]
        );
    }

    #[test]
    fn tolerates_prose_around_the_array() {
        let text = "Sure! Here you go:\n[{\"op\":\"add\",\"content\":\"y\"}]\nHope that helps.";
        assert_eq!(parse_ops(text), vec![MemoryOp::Add(item("y", &[], &[]))]);
    }

    #[test]
    fn skips_invalid_entries_but_keeps_valid_ones() {
        let text = r#"[
            {"op": "add"},
            {"op": "add", "content": "   "},
            {"op": "replace", "content": "no id"},
            {"op": "forget"},
            {"op": "unknown", "content": "z"},
            42,
            {"op": "add", "content": "kept", "tags": "not-an-array"},
            {"op": "add", "content": "survivor"}
        ]"#;
        assert_eq!(
            parse_ops(text),
            vec![MemoryOp::Add(item("survivor", &[], &[]))]
        );
    }

    #[test]
    fn trims_content_id_and_drops_blank_labels() {
        let text = r#"[{"op": "replace", "id": "  m1  ", "content": "  fact  ", "tags": ["  a ", "", "  "], "keywords": []}]"#;
        assert_eq!(
            parse_ops(text),
            vec![MemoryOp::Replace {
                id: MemoryId::from("m1"),
                item: item("fact", &["a"], &[]),
            }]
        );
    }

    #[test]
    fn ignores_irrelevant_fields_on_forget() {
        // A malformed `tags` on a forget must not reject it: forget never reads it.
        let text = r#"[{"op": "forget", "id": "m1", "tags": "oops"}]"#;
        assert_eq!(
            parse_ops(text),
            vec![MemoryOp::Forget {
                id: MemoryId::from("m1"),
            }]
        );
    }

    #[test]
    fn missing_array_yields_no_ops() {
        assert!(parse_ops("no json here").is_empty());
        assert!(parse_ops("{\"op\":\"add\",\"content\":\"x\"}").is_empty());
    }
}
