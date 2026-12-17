//! Protocol shared by the master and the workers, plus the master itself.

pub mod access;
pub mod environment;
mod master;
pub mod protocol;
mod queue;

pub use master::{Batch, Cluster};
pub use queue::JobOptions;
