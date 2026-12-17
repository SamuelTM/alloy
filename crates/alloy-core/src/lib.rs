//! Protocol shared by the master and the workers, plus the master itself.

mod master;
pub mod protocol;
mod queue;

pub use master::{Batch, Cluster};
pub use queue::JobOptions;
