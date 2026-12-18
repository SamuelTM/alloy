//! Measures how much memory the jobs use.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use alloy_core::protocol::Resources;
use anyhow::Result;
use sysinfo::{MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::sync::watch;

use crate::gpu;

const INTERVAL: Duration = Duration::from_millis(500);
const MB: u64 = 1024 * 1024;

#[derive(Default)]
struct Snapshot {
    children: HashMap<u32, Vec<u32>>,
    ram: HashMap<u32, u64>,
    gpu: gpu::Reading,
}

impl Snapshot {
    /// A process and everything it started.
    fn tree(&self, root: u32) -> Vec<u32> {
        let mut tree = vec![root];
        let mut next = 0;
        while let Some(pid) = tree.get(next) {
            tree.extend(self.children.get(pid).into_iter().flatten());
            next += 1;
        }
        tree
    }

    /// Says which limit a job is over, if any. `gpu_id` is its process id for the GPU,
    /// when it is not the usual one.
    fn over_limit(&self, root: u32, gpu_id: Option<u32>, declared: &Resources) -> Option<String> {
        let tree = self.tree(root);
        let sum = |usage: &HashMap<u32, u64>| -> u64 {
            tree.iter().filter_map(|pid| usage.get(pid)).sum()
        };
        let outside = gpu_id.and_then(|id| self.gpu.outside.get(&id));
        let ram = sum(&self.ram) / MB;
        let vram = (sum(&self.gpu.local) + outside.unwrap_or(&0)) / MB;
        let (ram_mb, vram_mb) = (declared.ram_mb, declared.vram_mb);

        // On a Mac both are the same memory, and nothing tells them apart.
        if cfg!(target_os = "macos") && vram_mb > 0 {
            let total = ram_mb + vram_mb;
            return (ram > total)
                .then(|| format!("used {ram} MB of RAM and GPU memory, but declared {total} MB"));
        }
        if ram > ram_mb {
            return Some(format!("used {ram} MB of RAM, but declared {ram_mb} MB"));
        }
        (vram > vram_mb).then(|| format!("used {vram} MB of GPU memory, but declared {vram_mb} MB"))
    }
}

/// Takes snapshots of all processes while some job is listening.
#[derive(Clone)]
pub struct Monitor(watch::Receiver<Arc<Snapshot>>);

impl Monitor {
    /// `with_gpu` also measures the GPU, for machines that give it.
    pub fn start(with_gpu: bool) -> Result<Self> {
        let mut system = System::new()?;
        let (sender, receiver) = watch::channel(Arc::default());
        std::thread::spawn(move || {
            let meter = with_gpu.then(gpu::Meter::open).flatten();
            while !sender.is_closed() {
                std::thread::sleep(INTERVAL);
                // The worker keeps one receiver, and each job adds another.
                if sender.receiver_count() > 1 {
                    let mut snapshot = take_snapshot(&mut system);
                    if let Some(meter) = &meter {
                        snapshot.gpu = meter.read(&snapshot.tree(std::process::id()));
                    }
                    sender.send_replace(Arc::new(snapshot));
                }
            }
        });
        Ok(Self(receiver))
    }

    /// Waits until the job uses more than it declared, and says what it used.
    pub async fn exceeds(mut self, root: u32, gpu_id: Option<u32>, declared: &Resources) -> String {
        loop {
            if self.0.changed().await.is_err() {
                // Without measurements there is nothing to report.
                std::future::pending::<()>().await;
            }
            let snapshot = self.0.borrow_and_update().clone();
            if let Some(error) = snapshot.over_limit(root, gpu_id, declared) {
                return error;
            }
        }
    }
}

/// Finds the processes of the jobs, and measures only those: on a machine with
/// many processes, measuring them all costs several times more.
fn take_snapshot(system: &mut System) -> Snapshot {
    // Enough to know which process started which.
    let all = ProcessRefreshKind::nothing().without_tasks();
    system.refresh_processes_specifics(ProcessesToUpdate::All, true, all);
    let mut snapshot = Snapshot::default();
    for (pid, process) in system.processes() {
        if let Some(parent) = process.parent() {
            let siblings = snapshot.children.entry(parent.as_u32()).or_default();
            siblings.push(pid.as_u32());
        }
    }
    measure(system, &mut snapshot);
    snapshot
}

/// Fills in the memory of the worker and everything it started.
fn measure(system: &mut System, snapshot: &mut Snapshot) {
    let jobs: Vec<Pid> = snapshot
        .tree(std::process::id())
        .into_iter()
        .map(Pid::from_u32)
        .collect();
    let memory = ProcessRefreshKind::nothing().with_memory().without_tasks();
    system.refresh_processes_specifics(ProcessesToUpdate::Some(&jobs), false, memory);
    for pid in jobs {
        if let Some(process) = system.process(pid) {
            let ram = footprint(pid.as_u32()).unwrap_or(process.memory());
            snapshot.ram.insert(pid.as_u32(), ram);
        }
    }
}

/// The memory that macOS charges to a process. The usual number misses the GPU.
#[cfg(target_os = "macos")]
fn footprint(pid: u32) -> Option<u64> {
    // SAFETY: the struct only has numbers, and it is the one of this version.
    unsafe {
        let mut info: libc::rusage_info_v2 = std::mem::zeroed();
        let buffer = (&raw mut info).cast();
        let status = libc::proc_pid_rusage(pid as i32, libc::RUSAGE_INFO_V2, buffer);
        (status == 0).then_some(info.ri_phys_footprint)
    }
}

#[cfg(not(target_os = "macos"))]
fn footprint(_pid: u32) -> Option<u64> {
    None
}

/// Memory that the machine can still give, whatever the configured limit.
pub fn available_mb() -> Result<u64> {
    let mut system = System::new()?;
    system.refresh_memory_specifics(MemoryRefreshKind::nothing().with_ram());
    Ok(system.available_memory() / MB)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DECLARED: Resources = Resources {
        threads: 1,
        ram_mb: 100,
        vram_mb: 50,
        disk_mb: 0,
    };

    /// Process 1 started 2, which started 3. Process 4 is not related.
    fn snapshot(ram: u64, vram: u64) -> Snapshot {
        Snapshot {
            children: HashMap::from([(1, vec![2]), (2, vec![3])]),
            ram: HashMap::from([(1, ram * MB), (4, 9000 * MB)]),
            gpu: gpu::Reading {
                local: HashMap::from([(3, vram * MB), (4, 9000 * MB)]),
                // Here the numbers belong to other processes, except for 70.
                outside: HashMap::from([(1, 9000 * MB), (70, 30 * MB)]),
            },
        }
    }

    #[test]
    fn jobs_within_their_limits_are_left_alone() {
        assert_eq!(snapshot(100, 50).over_limit(1, None, &DECLARED), None);
        assert_eq!(snapshot(100, 20).over_limit(1, Some(70), &DECLARED), None);
    }

    #[test]
    #[cfg(not(target_os = "macos"))]
    fn each_limit_is_checked() {
        let error = |snapshot: Snapshot, gpu_id| snapshot.over_limit(1, gpu_id, &DECLARED).unwrap();
        assert!(error(snapshot(101, 0), None).contains("101 MB of RAM"));
        assert!(error(snapshot(0, 51), None).contains("51 MB of GPU memory"));
        assert!(error(snapshot(0, 21), Some(70)).contains("51 MB of GPU memory"));
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn the_gpu_shares_the_ram_of_a_mac() {
        assert_eq!(snapshot(150, 0).over_limit(1, None, &DECLARED), None);
        assert!(snapshot(151, 0).over_limit(1, None, &DECLARED).is_some());
        let declared = Resources {
            vram_mb: 0,
            ..DECLARED
        };
        assert!(snapshot(101, 0).over_limit(1, None, &declared).is_some());
    }
}
