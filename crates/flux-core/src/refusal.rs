//! Why the engine refused an operation on an execution, carried inside the `io::Error` it
//! returns so the protocol layer can answer in its own terms instead of parsing a message.

use std::fmt;
use std::io;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionRefusal {
    /// No execution has this key.
    NotFound,
    /// The execution exists and has reached a terminal state.
    Closed,
}

impl fmt::Display for ExecutionRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotFound => "execution not found",
            // Temporal's wording for the same condition (`consts.ErrWorkflowCompleted`).
            Self::Closed => "workflow execution already completed",
        })
    }
}

impl std::error::Error for ExecutionRefusal {}

/// The refusal an engine error carries, if it is one.
pub fn execution_refusal(err: &io::Error) -> Option<ExecutionRefusal> {
    err.get_ref()?.downcast_ref::<ExecutionRefusal>().copied()
}
