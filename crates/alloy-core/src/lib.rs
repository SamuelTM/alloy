//! Protocol shared by the master and the workers, plus the master itself.

mod master;
pub mod protocol;

pub use master::{Batch, Cluster};
