//! Measures the GPU memory of each process, with what each system offers.
//!
//! macOS is not here: its GPU shares the RAM, so the memory of a process has both.

use std::collections::HashMap;

/// Bytes of GPU memory by process id.
pub type Usage = HashMap<u32, u64>;

#[derive(Default)]
pub struct Reading {
    pub local: Usage,
    /// What NVIDIA reports with process ids from outside of this container.
    pub outside: Usage,
}

#[cfg(target_os = "linux")]
pub use linux::{Meter, can_identify, identify};
#[cfg(target_os = "macos")]
pub use macos::Meter;
#[cfg(windows)]
pub use windows::Meter;

#[cfg(target_os = "macos")]
mod macos {
    pub struct Meter;

    impl Meter {
        pub fn open() -> Option<Self> {
            None
        }

        pub fn read(&self, _jobs: &[u32]) -> super::Reading {
            super::Reading::default()
        }
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashSet;
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;
    use std::process::Command;
    use std::time::Duration;

    use anyhow::{Context, Result, ensure};
    use uuid::Uuid;

    use super::{Reading, Usage};

    pub struct Meter {
        in_container: bool,
        nvidia: bool,
    }

    impl Meter {
        pub fn open() -> Option<Self> {
            Some(Self {
                in_container: in_container(),
                nvidia: read_nvidia().is_ok(),
            })
        }

        /// `jobs` has the processes of all jobs.
        pub fn read(&self, jobs: &[u32]) -> Reading {
            let mut reading = Reading {
                local: read_drm(jobs),
                ..Reading::default()
            };
            if self.nvidia {
                let usage = read_nvidia().unwrap_or_default();
                if self.in_container {
                    reading.outside = usage;
                } else {
                    for (pid, bytes) in usage {
                        *reading.local.entry(pid).or_default() += bytes;
                    }
                }
            }
            reading
        }
    }

    /// The kernel always gives this number to the namespace of the whole machine.
    fn in_container() -> bool {
        std::fs::read_link("/proc/self/ns/pid")
            .is_ok_and(|link| link.as_os_str() != "pid:[4026531836]")
    }

    fn read_nvidia() -> Result<Usage> {
        let output = Command::new("nvidia-smi")
            .arg("--query-compute-apps=pid,used_memory")
            .arg("--format=csv,noheader,nounits")
            .output()?;
        ensure!(output.status.success(), "nvidia-smi failed");
        Ok(parse_nvidia(&String::from_utf8_lossy(&output.stdout)))
    }

    /// A process has one line for each GPU that it uses.
    fn parse_nvidia(output: &str) -> Usage {
        let mut usage = Usage::new();
        for line in output.lines() {
            if let Some((pid, mb)) = line.split_once(',')
                && let (Ok(pid), Ok(mb)) = (pid.trim().parse(), mb.trim().parse::<u64>())
            {
                *usage.entry(pid).or_default() += mb << 20;
            }
        }
        usage
    }

    /// Drivers that are part of Linux, like the ones of AMD and Intel, report the
    /// memory in the files that each process has open.
    fn read_drm(jobs: &[u32]) -> Usage {
        let read = |&pid: &u32| {
            let files = std::fs::read_dir(format!("/proc/{pid}/fdinfo"));
            let infos = files.into_iter().flatten().flatten();
            let infos = infos.filter_map(|file| std::fs::read_to_string(file.path()).ok());
            (pid, sum_drm(infos))
        };
        jobs.iter().map(read).collect()
    }

    /// The same client can have many open files, and each one repeats its memory.
    ///
    /// shortcut: only counts the memory of the card, so GPUs that use the RAM are not
    /// limited. Count the other regions when somebody needs it.
    fn sum_drm(infos: impl Iterator<Item = String>) -> u64 {
        let mut clients = HashSet::new();
        let mut total = 0;
        for info in infos {
            let fields: Vec<_> = info
                .lines()
                .filter_map(|line| line.split_once(':'))
                .collect();
            let find = |name| fields.iter().find(|(key, _)| *key == name);
            let Some((_, client)) = find("drm-client-id") else {
                continue;
            };
            let device = find("drm-pdev").map_or("", |(_, device)| device);
            if !clients.insert(format!("{device} {client}")) {
                continue;
            }
            // Older drivers say "memory" for what is now called "resident". Some say both.
            let sum = |kind: &str| -> u64 {
                let regions = fields.iter().filter(|(key, _)| {
                    key.strip_prefix(kind).is_some_and(|region| {
                        region.starts_with("vram") || region.starts_with("local")
                    })
                });
                regions.map(|(_, size)| parse_size(size)).sum()
            };
            total += sum("drm-resident-").max(sum("drm-memory-"));
        }
        total
    }

    fn parse_size(size: &str) -> u64 {
        let mut words = size.split_whitespace();
        let number: u64 = words.next().and_then(|word| word.parse().ok()).unwrap_or(0);
        match words.next() {
            Some("KiB") => number << 10,
            Some("MiB") => number << 20,
            _ => number,
        }
    }

    /// Whether a job has to identify itself before it can be measured.
    pub fn can_identify() -> bool {
        in_container() && read_nvidia().is_ok()
    }

    /// Finds the process id that NVIDIA uses for a job, which is running
    /// `identify.py` at the other end of `job`.
    ///
    /// The job takes amounts of memory that only this worker knows, so it is the only
    /// process that grows by exactly that much each time.
    pub fn identify(mut job: UnixStream) -> Result<u32> {
        job.set_read_timeout(Some(Duration::from_secs(20)))?;
        let found = watch_growth(&mut job, read_nvidia);
        // Lets the job go on, whether it was found or not.
        job.write_all(&[0])?;
        found
    }

    /// `read` tells how much GPU memory each process uses.
    fn watch_growth<Job: Read + Write>(
        job: &mut Job,
        mut read: impl FnMut() -> Result<Usage>,
    ) -> Result<u32> {
        let wait = |job: &mut Job| -> Result<()> {
            let mut answer = [0];
            job.read_exact(&mut answer)?;
            ensure!(answer == *b"y", "the job could not use CUDA");
            Ok(())
        };
        wait(job)?;
        let mut before = read()?;
        let mut found: Option<HashSet<u32>> = None;
        for random in &Uuid::new_v4().as_bytes()[..3] {
            let chunks = 10 + random % 50;
            job.write_all(&[chunks])?;
            wait(job)?;
            let after = read()?;
            let growth = u64::from(chunks) << 21;
            let mut matches: HashSet<u32> = after
                .iter()
                .filter(|(pid, bytes)| **bytes == before.get(pid).unwrap_or(&0) + growth)
                .map(|(pid, _)| *pid)
                .collect();
            if let Some(found) = found {
                matches.retain(|pid| found.contains(pid));
            }
            found = Some(matches);
            before = after;
        }
        let found = found.unwrap_or_default();
        ensure!(found.len() == 1, "{} processes matched", found.len());
        found.into_iter().next().context("no process matched")
    }

    #[cfg(test)]
    mod tests {
        use std::cell::RefCell;

        use super::*;

        /// The other end of the channel: a job that takes the memory it is asked to.
        struct FakeJob<'a> {
            answer: u8,
            taken_mb: &'a RefCell<u64>,
        }

        impl Read for FakeJob<'_> {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                buffer[0] = self.answer;
                Ok(1)
            }
        }

        impl Write for FakeJob<'_> {
            fn write(&mut self, chunks: &[u8]) -> std::io::Result<usize> {
                *self.taken_mb.borrow_mut() += 2 * u64::from(chunks[0]);
                Ok(1)
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        /// Runs the search with a job as process 7. `others` gives the memory in MB
        /// of other processes, from what the job has taken so far.
        fn search(answer: u8, others: impl Fn(u64) -> Vec<(u32, u64)>) -> Result<u32> {
            let taken_mb = RefCell::new(0);
            let mut job = FakeJob {
                answer,
                taken_mb: &taken_mb,
            };
            watch_growth(&mut job, || {
                let taken = *taken_mb.borrow();
                let mut usage = Usage::from([(7, (100 + taken) << 20)]);
                usage.extend(others(taken).into_iter().map(|(pid, mb)| (pid, mb << 20)));
                Ok(usage)
            })
        }

        #[test]
        fn job_is_found_among_other_processes() {
            assert_eq!(search(b'y', |_| vec![]).unwrap(), 7);
            // One process does not change, and another grows on its own.
            assert_eq!(
                search(b'y', |taken| vec![(8, 500), (9, taken / 3)]).unwrap(),
                7
            );
        }

        #[test]
        fn job_is_not_guessed() {
            // Another process grows exactly like the job.
            let error = search(b'y', |taken| vec![(8, 900 + taken)]).unwrap_err();
            assert!(error.to_string().contains("2 processes matched"));
            // The job is not in the list, like in WSL.
            let hidden = |_| vec![(7, 100)];
            let error = search(b'y', hidden).unwrap_err();
            assert!(error.to_string().contains("0 processes matched"));
            let error = search(b'n', |_| vec![]).unwrap_err();
            assert!(error.to_string().contains("could not use CUDA"));
        }

        #[test]
        fn nvidia_lines_are_summed_by_process() {
            let usage = parse_nvidia("10, 100\n20, 7\n10, 50\n30, [N/A]\n");
            assert_eq!(usage, Usage::from([(10, 150 << 20), (20, 7 << 20)]));
        }

        #[test]
        fn drm_clients_are_counted_once() {
            let amd = "pos:\t0\ndrm-driver:\tamdgpu\ndrm-client-id:\t7\ndrm-pdev:\t0000:03:00.0\n\
                       drm-memory-vram:\t2048 KiB\ndrm-memory-gtt: \t512 KiB\n\
                       drm-resident-vram:\t2048 KiB\n";
            let other_card = amd.replace("03:00.0", "04:00.0");
            let intel = "drm-client-id: 9\ndrm-total-local0: 9 MiB\ndrm-resident-local0: 4 MiB\n";
            let file = "pos:\t0\nflags:\t02\n";
            let infos = [amd, amd, &other_card, intel, file].map(String::from);
            assert_eq!(sum_drm(infos.into_iter()), (2 + 2 + 4) << 20);
        }
    }
}

#[cfg(windows)]
mod windows {
    use std::ptr::{null, null_mut};

    use windows_sys::Win32::System::Performance::{
        PDH_FMT_COUNTERVALUE_ITEM_W, PDH_FMT_LARGE, PDH_HCOUNTER, PDH_HQUERY, PDH_MORE_DATA,
        PdhAddEnglishCounterW, PdhCollectQueryData, PdhGetFormattedCounterArrayW, PdhOpenQueryW,
    };

    use super::{Reading, Usage};

    /// Local is the memory of the card or, for a GPU without its own, the RAM it uses.
    const COUNTER: &str = r"\GPU Process Memory(*)\Local Usage";

    pub struct Meter {
        query: PDH_HQUERY,
        counter: PDH_HCOUNTER,
    }

    impl Meter {
        pub fn open() -> Option<Self> {
            let name: Vec<u16> = COUNTER.encode_utf16().chain([0]).collect();
            let (mut query, mut counter) = (null_mut(), null_mut());
            // SAFETY: the name ends with a zero, and both pointers are valid.
            // The query stays open until the worker ends.
            let opened = unsafe {
                PdhOpenQueryW(null(), 0, &mut query) == 0
                    && PdhAddEnglishCounterW(query, name.as_ptr(), 0, &mut counter) == 0
            };
            opened.then_some(Self { query, counter })
        }

        pub fn read(&self, _jobs: &[u32]) -> Reading {
            Reading {
                local: self.usage().unwrap_or_default(),
                ..Reading::default()
            }
        }

        fn usage(&self) -> Option<Usage> {
            const ITEM_SIZE: usize = size_of::<PDH_FMT_COUNTERVALUE_ITEM_W>();
            let (mut size, mut count) = (0, 0);
            let mut read = |size: &mut u32, items| {
                // SAFETY: Windows writes at most `size` bytes to `items`.
                unsafe {
                    PdhGetFormattedCounterArrayW(
                        self.counter,
                        PDH_FMT_LARGE,
                        size,
                        &mut count,
                        items,
                    )
                }
            };
            // SAFETY: the query is open.
            if unsafe { PdhCollectQueryData(self.query) } != 0
                || read(&mut size, null_mut()) != PDH_MORE_DATA
            {
                return None;
            }
            // The names are in the same buffer, after the items.
            let mut items: Vec<PDH_FMT_COUNTERVALUE_ITEM_W> =
                Vec::with_capacity((size as usize).div_ceil(ITEM_SIZE));
            if read(&mut size, items.as_mut_ptr()) != 0 {
                return None;
            }
            // SAFETY: Windows filled this many items.
            unsafe { items.set_len(count as usize) };

            let mut usage = Usage::new();
            for item in &items {
                // SAFETY: the name ends with a zero, and the value has the asked format.
                let (name, bytes) = unsafe {
                    let length = (0..).take_while(|&i| *item.szName.add(i) != 0).count();
                    let name = std::slice::from_raw_parts(item.szName, length);
                    (
                        String::from_utf16_lossy(name),
                        item.FmtValue.Anonymous.largeValue,
                    )
                };
                // Such as "pid_1234_luid_0x00000000_0x00009DE5_phys_0", one for each GPU.
                if let Some(pid) = name.split('_').nth(1).and_then(|pid| pid.parse().ok()) {
                    *usage.entry(pid).or_default() += u64::try_from(bytes).unwrap_or(0);
                }
            }
            Some(usage)
        }
    }
}
