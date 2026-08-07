//! Per-agent skill projection and reusable render buffers.

use std::sync::Arc;

use serde::Serialize;

use super::registry::{CatalogSnapshot, EmptySkillRegistry, SkillRegistry, SkillRegistryVersion};
use super::skill::{Skill, SkillDocument, SkillError, SkillId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CatalogBufferKind {
    Empty,
    ListJson,
    Context,
}

/// Per-agent skill view and cache.
pub struct SkillSet {
    registry: Arc<dyn SkillRegistry>,
    catalog_version: SkillRegistryVersion,
    catalog_buffer_kind: CatalogBufferKind,
    catalog_buffer: String,
    document_buffer: String,
}

impl SkillSet {
    /// A skill set over an empty registry.
    pub fn empty() -> Self {
        Self::from_registry(Arc::new(EmptySkillRegistry))
    }

    pub(crate) fn from_registry(registry: Arc<dyn SkillRegistry>) -> Self {
        Self {
            registry,
            catalog_version: 0,
            catalog_buffer_kind: CatalogBufferKind::Empty,
            catalog_buffer: String::new(),
            document_buffer: String::new(),
        }
    }

    /// Re-scan the backing registry. The next catalog render observes the new
    /// snapshot version and refreshes its cache.
    pub fn reload(&self) -> Result<(), SkillError> {
        self.registry.reload()
    }

    /// JSON catalog for tool output. The returned borrow is valid until the next
    /// mutable method call on this `SkillSet`.
    pub fn list_skill(&mut self) -> Result<&str, SkillError> {
        let snapshot = self.registry.catalog();
        if !self.catalog_cache_is_fresh(&snapshot, CatalogBufferKind::ListJson) {
            self.render_list_json(&snapshot);
        }
        Ok(&self.catalog_buffer)
    }

    /// Prompt-facing catalog summary. The returned borrow is valid until the
    /// next mutable method call on this `SkillSet`.
    pub fn catalog_context(&mut self) -> &str {
        let snapshot = self.registry.catalog();
        if !self.catalog_cache_is_fresh(&snapshot, CatalogBufferKind::Context) {
            self.render_catalog_context(&snapshot);
        }
        &self.catalog_buffer
    }

    /// Read and render one activated skill document.
    pub fn activate_skill(&mut self, id: &SkillId) -> Result<SkillDocument, SkillError> {
        self.document_buffer.clear();
        self.registry
            .load_document_into(id, &mut self.document_buffer)?;
        Ok(SkillDocument::new(self.document_buffer.clone()))
    }

    fn catalog_cache_is_fresh(&self, snapshot: &CatalogSnapshot, kind: CatalogBufferKind) -> bool {
        self.catalog_version == snapshot.version() && self.catalog_buffer_kind == kind
    }

    fn render_list_json(&mut self, snapshot: &CatalogSnapshot) {
        let entries: Vec<SkillCatalogEntry<'_>> = snapshot
            .skills()
            .iter()
            .map(SkillCatalogEntry::from)
            .collect();
        self.catalog_buffer.clear();
        match serde_json::to_string(&entries) {
            Ok(json) => self.catalog_buffer.push_str(&json),
            // The catalog DTOs are plain borrowed data, so serialization cannot
            // fail in practice; degrade to an empty array instead of panicking.
            Err(_) => self.catalog_buffer.push_str("[]"),
        }
        self.catalog_version = snapshot.version();
        self.catalog_buffer_kind = CatalogBufferKind::ListJson;
    }

    fn render_catalog_context(&mut self, snapshot: &CatalogSnapshot) {
        self.catalog_buffer.clear();
        self.catalog_buffer.push_str("Available skills:\n");
        for skill in snapshot.skills() {
            self.catalog_buffer.push_str("- ");
            self.catalog_buffer.push_str(skill.id().as_str());
            self.catalog_buffer.push_str(": ");
            self.catalog_buffer.push_str(skill.description());
            self.catalog_buffer.push('\n');
        }
        self.catalog_version = snapshot.version();
        self.catalog_buffer_kind = CatalogBufferKind::Context;
    }
}

/// Serialized shape of one catalog entry.
///
/// Field declaration order is the wire contract: `serde_json` emits keys in
/// this order, matching the golden catalog fixture. `author` is omitted when
/// absent rather than serialized as `null`.
#[derive(Serialize)]
struct SkillCatalogEntry<'a> {
    id: &'a str,
    name: &'a str,
    description: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    author: Option<&'a str>,
    file: &'a str,
    metadata: SkillCatalogMetadata<'a>,
}

/// Serialized shape of a catalog entry's `metadata` object.
#[derive(Serialize)]
struct SkillCatalogMetadata<'a> {
    cap_groups: &'a [String],
    manage_mode: &'static str,
    category: &'a [String],
    peripherals: &'a [String],
    tags: &'a [String],
}

impl<'a> From<&'a Skill> for SkillCatalogEntry<'a> {
    fn from(skill: &'a Skill) -> Self {
        let metadata = skill.metadata();
        Self {
            id: skill.id().as_str(),
            name: skill.name(),
            description: skill.description(),
            author: skill.author(),
            file: skill.file(),
            metadata: SkillCatalogMetadata {
                cap_groups: metadata.cap_groups(),
                manage_mode: metadata.manage_mode().into(),
                category: metadata.category(),
                peripherals: metadata.peripherals(),
                tags: metadata.tags(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata<'a>(cap_groups: &'a [String], empty: &'a [String]) -> SkillCatalogMetadata<'a> {
        SkillCatalogMetadata {
            cap_groups,
            manage_mode: "readonly",
            category: empty,
            peripherals: empty,
            tags: empty,
        }
    }

    /// The key order is a wire contract; guard it against field reordering and
    /// confirm serde escaping matches the previous hand-written serializer.
    #[test]
    fn catalog_entry_serializes_fields_in_contract_order_with_escaping() {
        let cap_groups = vec!["cap_lua".to_string()];
        let empty: Vec<String> = Vec::new();
        let entry = SkillCatalogEntry {
            id: "demo",
            name: "demo",
            description: "line1\nline2 \"q\" \\ tab\t",
            author: Some("me"),
            file: "demo/SKILL.md",
            metadata: metadata(&cap_groups, &empty),
        };

        let json = serde_json::to_string(&entry).unwrap_or_default();

        assert_eq!(
            json,
            r#"{"id":"demo","name":"demo","description":"line1\nline2 \"q\" \\ tab\t","author":"me","file":"demo/SKILL.md","metadata":{"cap_groups":["cap_lua"],"manage_mode":"readonly","category":[],"peripherals":[],"tags":[]}}"#
        );
    }

    /// An absent author is omitted entirely rather than emitted as `null`.
    #[test]
    fn catalog_entry_omits_absent_author() {
        let empty: Vec<String> = Vec::new();
        let entry = SkillCatalogEntry {
            id: "demo",
            name: "demo",
            description: "d",
            author: None,
            file: "demo/SKILL.md",
            metadata: metadata(&empty, &empty),
        };

        let json = serde_json::to_string(&entry).unwrap_or_default();

        assert!(!json.contains("author"), "absent author must not appear");
        assert_eq!(
            json,
            r#"{"id":"demo","name":"demo","description":"d","file":"demo/SKILL.md","metadata":{"cap_groups":[],"manage_mode":"readonly","category":[],"peripherals":[],"tags":[]}}"#
        );
    }
}
