//! Workflow definitions, Event ingress, and Event ID rule matching.
//!
//! Workflow Runtime implementation used by Event Router.

#![no_std]

extern crate alloc;

mod definition;
mod event;
mod ingress;
mod rule;
mod runtime;

pub use definition::{
    WorkflowDefinition, WorkflowDefinitionError, WorkflowId, WorkflowIdError, WorkflowLoadError,
    WorkflowUnloadError,
};
pub use event::{
    EmitError, EmitRejection, Event, EventEmitter, EventId, EventIdError, EventInputMode,
};
pub use rule::{Rule, RuleError};
pub use runtime::{WorkflowExecutionError, WorkflowFailure, WorkflowInfo};
#[doc(hidden)]
pub use runtime::{WorkflowRuntime, WorkflowRuntimeView};
