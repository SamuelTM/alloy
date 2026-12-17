//! Measures how much memory the jobs use.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use sysinfo::{MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::sync::watch;

const INTERVAL: Duration = Duration::from_millis(500);
const MB: u64 = 1024 * 1024;

#[derive(Default)]
pub struct Snapshot {
    children: HashMap<Pid, Vec<Pid>>,
    memory: HashMap<Pid, u64>,
}

impl Snapshot {
    /// Memory used by a process and everything it started.
    pub fn tree_mb(&self, root: u32) -> u64 {
        let mut total = 0;
        let mut stack = vec![Pid::from_u32(root)];
        while let Some(pid) = stack.pop() {
            total += self.memory.get(&pid).unwrap_or(&0);
            stack.extend(self.children.get(&pid).into_iter().flatten());
        }
        total / MB
    }
}

/// Takes snapshots of all processes while some job is listening.
#[derive(Clone)]
pub struct Monitor(watch::Receiver<Arc<Snapshot>>);

impl Monitor {
    pub fn start() -> Result<Self> {
        let mut system = System::new()?;
        let (sender, receiver) = watch::channel(Arc::default());
        std::thread::spawn(move || {
            while !sender.is_closed() {
                std::thread::sleep(INTERVAL);
                // The worker keeps one receiver, and each job adds another.
                if sender.receiver_count() > 1 {
                    sender.send_replace(Arc::new(take_snapshot(&mut system)));
                }
            }
        });
        Ok(Self(receiver))
    }

    /// Waits until the process tree uses more than `limit_mb`.
    pub async fn exceeds(mut self, root: u32, limit_mb: u64) -> u64 {
        loop {
            if self.0.changed().await.is_err() {
                // Without measurements there is nothing to report.
                std::future::pending::<()>().await;
            }
            let used = self.0.borrow_and_update().tree_mb(root);
            if used > limit_mb {
                return used;
            }
        }
    }
}

fn take_snapshot(system: &mut System) -> Snapshot {
    system.refresh_processes_specifics(
        ProcessesToUpdate::All,
        true,
        ProcessRefreshKind::nothing().with_memory().without_tasks(),
    );
    let mut snapshot = Snapshot::default();
    for (&pid, process) in system.processes() {
        snapshot.memory.insert(pid, process.memory());
        if let Some(parent) = process.parent() {
            snapshot.children.entry(parent).or_default().push(pid);
        }
    }
    snapshot
}

/// Memory that the machine can still give, whatever the configured limit.
pub fn available_mb() -> Result<u64> {
    let mut system = System::new()?;
    system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
    Ok(system.available_memory() / MB)
}
