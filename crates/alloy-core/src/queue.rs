//! Job bookkeeping of the master, free of network code.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use crate::environment::Environment;
use crate::protocol::{
    Engine, FailReason, Heartbeat, JobRequest, JobResponse, Outcome, Resources, WorkRequest,
};

/// How many times a job may fail or lose its worker before giving up.
const MAX_ATTEMPTS: u32 = 3;
/// How long a worker is not offered a kind of job that it refused.
const REFUSAL_TIME: Duration = Duration::from_secs(10 * 60);
/// The same, when the cause of the refusal may be gone soon.
const RETRY_TIME: Duration = Duration::from_secs(15);
/// A worker that has not asked for work for this long is considered gone.
const WORKER_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
pub struct JobOptions {
    /// Reuse the outputs of equal jobs, and store outputs for later batches.
    pub resume: bool,
    pub environment: Option<Environment>,
    pub resources: Resources,
    pub timeout: Duration,
    pub lease: Duration,
}

pub type Output = anyhow::Result<Vec<u8>>;

/// What a batch gets for each job: the index of the job, its output, and the name
/// of the node that ran it. Failed jobs and saved outputs have no node.
pub type Delivery = (usize, Output, Option<String>);

pub struct Job {
    pub request: JobRequest,
    pub index: usize,
    pub sender: mpsc::UnboundedSender<Delivery>,
    /// Object where the output is kept for later batches.
    pub save_as: Option<String>,
    /// Name of the node that gave the output.
    pub worker: Option<String>,
    failures: u32,
    /// Session of the worker that has the job, or had it last.
    holder: Option<String>,
    /// Sessions of the workers where the job failed.
    failed_on: Vec<String>,
    /// When the current worker is considered lost. `None` while pending.
    deadline: Option<Instant>,
}

impl Job {
    pub fn new(
        request: JobRequest,
        index: usize,
        sender: mpsc::UnboundedSender<Delivery>,
        save_as: Option<String>,
    ) -> Self {
        Self {
            request,
            index,
            sender,
            save_as,
            worker: None,
            failures: 0,
            holder: None,
            failed_on: Vec::new(),
            deadline: None,
        }
    }

    fn lease_end(&self, now: Instant) -> Instant {
        now + Duration::from_millis(self.request.lease_ms)
    }
}

/// Jobs of the same kind are refused together, so that a batch of 1,000 equal
/// jobs does not cause 1,000 refusals.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Kind {
    engine: Engine,
    module: String,
    environment: Option<String>,
    resources: Resources,
}

impl Kind {
    fn of(request: &JobRequest) -> Self {
        Self {
            engine: request.engine,
            module: request.module.clone(),
            environment: request.environment.as_ref().map(|env| env.hash.clone()),
            resources: request.resources,
        }
    }

    fn can_run_on(&self, resources: &Resources, allow_install: bool, engines: &[Engine]) -> bool {
        self.resources.fits(resources)
            && (allow_install || self.environment.is_none())
            && engines.contains(&self.engine)
    }
}

struct Refusal {
    until: Instant,
    message: String,
}

struct SeenWorker {
    limits: Resources,
    allow_install: bool,
    engines: Vec<Engine>,
    at: Instant,
}

/// Where the output of a finished job is.
#[derive(Debug)]
pub enum Stored {
    Object(String),
    /// Inside the message, as text.
    Inline(String),
}

/// A job that left the queue, with its output or its error.
pub type Finished = (Job, Result<Stored, String>);

#[derive(Default)]
pub struct Queue {
    jobs: HashMap<String, Job>,
    /// Jobs that wait for a worker, by kind, the oldest kind first.
    /// May still list finished jobs. `take` removes them.
    pending: Vec<(Kind, VecDeque<String>)>,
    /// Refusals by worker session.
    refusals: HashMap<(String, Kind), Refusal>,
    /// Workers by session.
    workers: HashMap<String, SeenWorker>,
}

impl Queue {
    pub fn push(&mut self, job: Job) {
        let id = job.request.job_id.clone();
        self.pending_of(Kind::of(&job.request))
            .push_back(id.clone());
        self.jobs.insert(id, job);
    }

    fn pending_of(&mut self, kind: Kind) -> &mut VecDeque<String> {
        let known = self.pending.iter().position(|(other, _)| *other == kind);
        let position = known.unwrap_or_else(|| {
            self.pending.push((kind, VecDeque::new()));
            self.pending.len() - 1
        });
        &mut self.pending[position].1
    }

    /// Whether some job waits for a worker.
    pub fn has_pending(&self) -> bool {
        let mut ids = self.pending.iter().flat_map(|(_, ids)| ids);
        ids.any(|id| self.jobs.get(id).is_some_and(|job| !job.sender.is_closed()))
    }

    /// Picks the first job that the worker can run now, and starts its lease.
    // shortcut: small jobs can keep a big one waiting forever,
    // reserve nodes for big jobs if that happens in practice.
    pub fn take(&mut self, work: &WorkRequest, now: Instant) -> Option<JobRequest> {
        let seen = SeenWorker {
            limits: work.limits,
            allow_install: work.allow_install,
            engines: work.engines.clone(),
            at: now,
        };
        self.workers.insert(work.session.clone(), seen);

        // Forget finished jobs, and batches that nobody is reading anymore. Only the
        // front of each kind is checked, so that this does not grow with the queue.
        for (_, ids) in &mut self.pending {
            while let Some(id) = ids.front() {
                match self.jobs.get(id) {
                    Some(job) if !job.sender.is_closed() => break,
                    Some(_) => drop(self.jobs.remove(id)),
                    None => {}
                }
                ids.pop_front();
            }
        }
        self.pending.retain(|(_, ids)| !ids.is_empty());

        let (group, position) =
            self.pending
                .iter()
                .enumerate()
                .find_map(|(group, (kind, ids))| {
                    if !kind.can_run_on(&work.free, work.allow_install, &work.engines)
                        || self.refused(&work.session, kind, now)
                    {
                        return None;
                    }
                    let wanted = |id: &String| {
                        self.jobs.get(id).is_some_and(|job| {
                            !self.better_elsewhere(job, kind, &work.session, now)
                        })
                    };
                    Some((group, ids.iter().position(wanted)?))
                })?;
        let id = self.pending[group].1.remove(position)?;
        let job = self.jobs.get_mut(&id)?;
        job.request.attempt += 1;
        job.holder = Some(work.session.clone());
        job.deadline = Some(job.lease_end(now));
        Some(job.request.clone())
    }

    /// Whether the job failed on this worker and another one has not tried it yet.
    /// The cause may be the machine, like a missing package.
    fn better_elsewhere(&self, job: &Job, kind: &Kind, session: &str, now: Instant) -> bool {
        let failed_on = |session: &str| job.failed_on.iter().any(|failed| failed == session);
        failed_on(session)
            && self.workers.iter().any(|(other, worker)| {
                !failed_on(other)
                    && worker.at + WORKER_TIMEOUT > now
                    && kind.can_run_on(&worker.limits, worker.allow_install, &worker.engines)
                    && !self.refused(other, kind, now)
            })
    }

    fn refused(&self, session: &str, kind: &Kind, now: Instant) -> bool {
        self.refusals
            .get(&(session.into(), kind.clone()))
            .is_some_and(|refusal| refusal.until > now)
    }

    /// Explains why some jobs cannot run on any connected worker, if that is so.
    pub fn stuck(&mut self, now: Instant) -> Option<String> {
        self.workers
            .retain(|_, worker| worker.at + WORKER_TIMEOUT > now);
        self.refusals.retain(|_, refusal| refusal.until > now);

        let stuck = self.pending.iter().filter(|(kind, _)| {
            !self.workers.iter().any(|(session, worker)| {
                kind.can_run_on(&worker.limits, worker.allow_install, &worker.engines)
                    && !self.refused(session, kind, now)
            })
        });
        let waiting = |ids: &VecDeque<String>| {
            let jobs = ids.iter().filter_map(|id| self.jobs.get(id));
            jobs.filter(|job| !job.sender.is_closed()).count()
        };
        let stuck: Vec<_> = stuck.map(|(kind, ids)| (kind, waiting(ids))).collect();
        let count: usize = stuck.iter().map(|(_, count)| count).sum();
        let (kind, _) = stuck.iter().find(|(_, count)| *count > 0)?;
        let Resources {
            threads,
            ram_mb,
            vram_mb,
            disk_mb,
        } = kind.resources;
        let mut text = format!(
            "{count} jobs waiting, NO_ELIGIBLE_WORKER: {} workers connected, none can run a job \
             that needs {threads} threads, {ram_mb} MB of RAM, {vram_mb} MB of GPU memory and {disk_mb} MB of disk",
            self.workers.len()
        );
        if kind.environment.is_some() {
            text += " and allow_install";
        }
        if kind.engine == Engine::Wasm {
            text += " and the wasm engine";
        }
        let refusal = self.refusals.iter().find(|((_, other), _)| other == *kind);
        if let Some((_, refusal)) = refusal {
            text += &format!(". Refused by {}", refusal.message);
        }
        Some(text)
    }

    /// Keeps the lease of a job that a worker is running. Returns whether the job
    /// is still wanted from that worker, or `None` if it belongs to another master.
    pub fn renew(&mut self, heartbeat: &Heartbeat, now: Instant) -> Option<bool> {
        let job = self.jobs.get_mut(&heartbeat.job_id)?;
        if job.sender.is_closed() {
            // Nobody is reading the batch anymore.
            self.jobs.remove(&heartbeat.job_id);
            return Some(false);
        }
        let wanted = job.request.attempt == heartbeat.attempt && job.deadline.is_some();
        if wanted {
            job.deadline = Some(job.lease_end(now));
        }
        Some(wanted)
    }

    /// Whether the job belongs to this master and is not over.
    pub fn has(&self, job_id: &str) -> bool {
        self.jobs.contains_key(job_id)
    }

    /// Records a response. Returns the job if it is over.
    pub fn finish(&mut self, response: JobResponse, now: Instant) -> Option<Finished> {
        // Unknown jobs are duplicates or belong to another master.
        let job = self.jobs.get(&response.job_id)?;
        match response.outcome {
            // Good from any attempt, even one that was considered lost.
            Outcome::Success { output, data } => {
                let mut job = self.jobs.remove(&response.job_id)?;
                job.worker = Some(response.worker);
                let stored = data.map_or(Stored::Object(output), Stored::Inline);
                Some((job, Ok(stored)))
            }
            Outcome::Failed { reason, error } => {
                if job.request.attempt != response.attempt || job.deadline.is_none() {
                    return None;
                }
                let error = format!("{reason:?}: {error}");
                // These would happen again on any node.
                if matches!(
                    reason,
                    FailReason::ResourceLimitExceeded | FailReason::Timeout
                ) {
                    let job = self.jobs.remove(&response.job_id)?;
                    return Some((job, Err(format!("failed: {error}"))));
                }
                self.fail(&response.job_id, error)
            }
            Outcome::Rejected { error, transient } => {
                let kind = Kind::of(&job.request);
                let refusal = Refusal {
                    until: now + if transient { RETRY_TIME } else { REFUSAL_TIME },
                    message: format!("{}: {error}", response.worker),
                };
                let current = job.request.attempt == response.attempt && job.deadline.is_some();
                self.refusals.insert((response.session, kind), refusal);
                if current {
                    self.put_back(&response.job_id);
                }
                None
            }
        }
    }

    /// Takes jobs back from workers that went silent. Returns those that are over.
    pub fn expire(&mut self, now: Instant) -> Vec<Finished> {
        let lost: Vec<String> = self
            .jobs
            .iter()
            .filter(|(_, job)| job.deadline.is_some_and(|deadline| deadline <= now))
            .map(|(id, _)| id.clone())
            .collect();
        lost.iter()
            .filter_map(|id| self.fail(id, "the worker stopped responding".into()))
            .collect()
    }

    fn fail(&mut self, id: &str, error: String) -> Option<Finished> {
        let job = self.jobs.get_mut(id)?;
        job.failures += 1;
        job.failed_on.extend(job.holder.clone());
        if job.failures < MAX_ATTEMPTS {
            self.put_back(id);
            return None;
        }
        let job = self.jobs.remove(id)?;
        let error = format!("failed {MAX_ATTEMPTS} times, last error: {error}");
        Some((job, Err(error)))
    }

    fn put_back(&mut self, id: &str) {
        if let Some(job) = self.jobs.get_mut(id) {
            job.deadline = None;
            let kind = Kind::of(&job.request);
            self.pending_of(kind).push_front(id.into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{EnvironmentRef, PROTOCOL};

    const LEASE: Duration = Duration::from_secs(30);
    const NEEDED: Resources = Resources {
        threads: 1,
        ram_mb: 100,
        vram_mb: 0,
        disk_mb: 100,
    };

    fn queue_with_job() -> (Queue, mpsc::UnboundedReceiver<Delivery>) {
        queue_with(|_| {})
    }

    fn queue_with(
        change: impl FnOnce(&mut JobRequest),
    ) -> (Queue, mpsc::UnboundedReceiver<Delivery>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut request = JobRequest {
            protocol: PROTOCOL,
            job_id: "a".into(),
            attempt: 0,
            engine: Engine::Native,
            module: String::new(),
            environment: None,
            inputs: vec![],
            inline_input: None,
            resources: NEEDED,
            timeout_ms: 0,
            lease_ms: LEASE.as_millis() as u64,
        };
        change(&mut request);
        let mut queue = Queue::default();
        queue.push(Job::new(request, 0, sender, None));
        (queue, receiver)
    }

    fn worker(session: &str, free: Resources) -> WorkRequest {
        WorkRequest {
            protocol: PROTOCOL,
            worker: session.into(),
            session: session.into(),
            limits: free,
            allow_install: false,
            engines: vec![Engine::Native],
            free,
        }
    }

    fn response(attempt: u32, outcome: Outcome) -> JobResponse {
        JobResponse {
            job_id: "a".into(),
            attempt,
            worker: "first".into(),
            session: "first".into(),
            outcome,
        }
    }

    fn success() -> Outcome {
        Outcome::Success {
            output: "x".into(),
            data: None,
        }
    }

    fn failure() -> Outcome {
        Outcome::Failed {
            reason: FailReason::Exception,
            error: "boom".into(),
        }
    }

    #[test]
    fn lost_job_goes_to_another_worker_and_finishes_once() {
        let (mut queue, _receiver) = queue_with_job();
        let start = Instant::now();
        assert_eq!(
            queue.take(&worker("first", NEEDED), start).unwrap().attempt,
            1
        );
        assert!(queue.take(&worker("first", NEEDED), start).is_none());

        assert!(queue.expire(start + LEASE).is_empty());
        assert_eq!(
            queue
                .take(&worker("first", NEEDED), start + LEASE)
                .unwrap()
                .attempt,
            2
        );

        // The first worker was only slow. Its result counts, the second does not.
        assert!(
            queue
                .finish(response(1, success()), Instant::now())
                .is_some()
        );
        assert!(
            queue
                .finish(response(2, success()), Instant::now())
                .is_none()
        );
    }

    #[test]
    fn job_waits_for_a_node_where_everything_fits() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        let little_ram = Resources {
            threads: 8,
            ram_mb: 99,
            vram_mb: 9999,
            disk_mb: 9999,
        };
        assert!(queue.take(&worker("first", little_ram), now).is_none());
        assert!(queue.take(&worker("first", NEEDED), now).is_some());
    }

    #[test]
    fn refused_job_goes_to_another_worker_without_using_an_attempt() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        let (first, second) = (worker("first", NEEDED), worker("second", NEEDED));
        for attempt in 1..=MAX_ATTEMPTS + 1 {
            let later = now + REFUSAL_TIME * (attempt - 1);
            assert!(queue.take(&first, later).is_some());
            let rejected = Outcome::Rejected {
                error: "no python".into(),
                transient: false,
            };
            assert!(queue.finish(response(attempt, rejected), later).is_none());
            assert!(queue.take(&first, later).is_none());
        }
        let later = now + REFUSAL_TIME * MAX_ATTEMPTS;
        assert!(queue.stuck(later).unwrap().contains("no python"));
        assert!(queue.take(&second, later).is_some());
        assert!(queue.stuck(later).is_none());
    }

    #[test]
    fn worker_with_a_passing_problem_gets_the_job_again_soon() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        let first = worker("first", NEEDED);
        queue.take(&first, now);
        let rejected = Outcome::Rejected {
            error: "the download stalled".into(),
            transient: true,
        };
        assert!(queue.finish(response(1, rejected), now).is_none());
        assert!(queue.take(&first, now + RETRY_TIME / 2).is_none());
        assert_eq!(queue.take(&first, now + RETRY_TIME).unwrap().attempt, 2);
    }

    #[test]
    fn reports_jobs_that_no_worker_can_run() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        assert!(queue.stuck(now).unwrap().contains("0 workers"));
        // A busy worker will have room later.
        let mut busy = worker("first", NEEDED);
        busy.free = Resources::default();
        queue.take(&busy, now);
        assert!(queue.stuck(now).is_none());
        assert!(queue.stuck(now + WORKER_TIMEOUT).is_some());
    }

    #[test]
    fn gpu_job_only_goes_to_nodes_that_give_a_gpu() {
        let (mut queue, _receiver) = queue_with(|request| request.resources.vram_mb = 4000);
        let now = Instant::now();
        let with_gpu = Resources {
            vram_mb: 4000,
            ..NEEDED
        };
        assert!(queue.take(&worker("first", NEEDED), now).is_none());
        assert!(queue.take(&worker("second", with_gpu), now).is_some());
    }

    #[test]
    fn offers_of_older_workers_have_no_gpu() {
        let offer = r#"{"threads": 1, "ram_mb": 100, "disk_mb": 100}"#;
        assert_eq!(serde_json::from_str::<Resources>(offer).unwrap(), NEEDED);
    }

    #[test]
    fn programs_older_than_the_version_field_have_version_1() {
        let request = r#"{"worker": "", "session": "", "allow_install": false,
            "limits": {"threads": 1, "ram_mb": 1, "disk_mb": 1},
            "free": {"threads": 1, "ram_mb": 1, "disk_mb": 1}}"#;
        let request = serde_json::from_str::<WorkRequest>(request).unwrap();
        assert_eq!(request.protocol, 1);
        assert_eq!(request.engines, [Engine::Native]);
    }

    #[test]
    fn wasm_job_only_goes_to_nodes_with_that_engine() {
        let (mut queue, _receiver) = queue_with(|request| request.engine = Engine::Wasm);
        let now = Instant::now();
        let mut node = worker("first", NEEDED);
        assert!(queue.take(&node, now).is_none());
        assert!(queue.stuck(now).unwrap().contains("wasm engine"));
        node.engines = vec![Engine::Wasm];
        assert_eq!(queue.take(&node, now).unwrap().engine, Engine::Wasm);
    }

    #[test]
    fn job_with_packages_only_goes_to_nodes_that_may_install_them() {
        let (mut queue, _receiver) = queue_with(|request| {
            request.environment = Some(EnvironmentRef {
                object: String::new(),
                hash: String::new(),
            })
        });
        let now = Instant::now();
        let mut node = worker("first", NEEDED);
        assert!(queue.take(&node, now).is_none());
        assert!(queue.stuck(now).unwrap().contains("allow_install"));
        node.allow_install = true;
        assert!(queue.take(&node, now).is_some());
    }

    #[test]
    fn exceeding_the_declared_resources_or_time_is_final() {
        for reason in [FailReason::ResourceLimitExceeded, FailReason::Timeout] {
            let (mut queue, _receiver) = queue_with_job();
            queue.take(&worker("first", NEEDED), Instant::now());
            let outcome = Outcome::Failed {
                reason,
                error: String::new(),
            };
            assert!(queue.finish(response(1, outcome), Instant::now()).is_some());
        }
    }

    #[test]
    fn heartbeat_keeps_the_job() {
        let (mut queue, _receiver) = queue_with_job();
        let start = Instant::now();
        queue.take(&worker("first", NEEDED), start);
        let heartbeat = Heartbeat {
            job_id: "a".into(),
            attempt: 1,
        };
        assert_eq!(queue.renew(&heartbeat, start + LEASE / 2), Some(true));
        queue.expire(start + LEASE);
        assert!(
            queue
                .take(&worker("first", NEEDED), start + LEASE)
                .is_none()
        );
    }

    #[test]
    fn heartbeat_of_a_job_that_is_not_wanted_is_told_so() {
        let (mut queue, receiver) = queue_with_job();
        let start = Instant::now();
        queue.take(&worker("first", NEEDED), start);
        let heartbeat = |job_id: &str, attempt| Heartbeat {
            job_id: job_id.into(),
            attempt,
        };
        assert_eq!(queue.renew(&heartbeat("of another master", 1), start), None);

        // The worker was too slow, and the job went to another one.
        queue.expire(start + LEASE);
        queue.take(&worker("second", NEEDED), start + LEASE);
        assert_eq!(queue.renew(&heartbeat("a", 1), start + LEASE), Some(false));
        assert_eq!(queue.renew(&heartbeat("a", 2), start + LEASE), Some(true));

        // The script stopped reading the batch.
        drop(receiver);
        assert_eq!(queue.renew(&heartbeat("a", 2), start + LEASE), Some(false));
        assert!(queue.jobs.is_empty());
    }

    #[test]
    fn failed_job_goes_to_a_worker_that_has_not_tried_it() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        let (first, second) = (worker("first", NEEDED), worker("second", NEEDED));
        // The second worker is busy, but it is there.
        let mut busy = worker("second", NEEDED);
        busy.free = Resources::default();
        queue.take(&busy, now);

        queue.take(&first, now);
        assert!(queue.finish(response(1, failure()), now).is_none());
        assert!(queue.take(&first, now).is_none());
        assert_eq!(queue.take(&second, now).unwrap().attempt, 2);

        // When all of them failed, or the others left, any worker may try again.
        let mut failed = response(2, failure());
        failed.session = "second".into();
        assert!(queue.finish(failed, now).is_none());
        assert!(queue.take(&first, now).is_some());
        assert!(queue.finish(response(3, failure()), now).is_some());

        let (mut queue, _receiver) = queue_with_job();
        queue.take(&busy, now);
        queue.take(&first, now);
        assert!(queue.finish(response(1, failure()), now).is_none());
        assert!(queue.take(&first, now + WORKER_TIMEOUT).is_some());
    }

    #[test]
    fn handing_out_a_job_does_not_look_at_the_whole_queue() {
        let (mut queue, _receiver) = queue_with_job();
        let (sender, _receiver) = mpsc::unbounded_channel();
        let mut request = queue.jobs["a"].request.clone();
        for index in 0..30_000 {
            request.job_id = index.to_string();
            queue.push(Job::new(request.clone(), index, sender.clone(), None));
        }
        let start = Instant::now();
        while queue.take(&worker("first", NEEDED), start).is_some() {}
        // Looking at every job each time took about a thousand times longer.
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(queue.jobs.values().all(|job| job.deadline.is_some()));
    }

    #[test]
    fn result_that_arrives_twice_counts_once() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        queue.take(&worker("first", NEEDED), now);
        for _ in 0..MAX_ATTEMPTS {
            assert!(queue.has("a"));
            assert!(queue.finish(response(1, failure()), now).is_none());
        }
        assert_eq!(queue.jobs["a"].failures, 1);
    }

    #[test]
    fn gives_up_after_the_last_attempt() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        for attempt in 1..MAX_ATTEMPTS {
            queue.take(&worker("first", NEEDED), now);
            assert!(
                queue
                    .finish(response(attempt, failure()), Instant::now())
                    .is_none()
            );
        }
        queue.take(&worker("first", NEEDED), now);
        // A late failure of an old attempt does not count.
        assert!(
            queue
                .finish(response(1, failure()), Instant::now())
                .is_none()
        );
        let (_, result) = queue
            .finish(response(MAX_ATTEMPTS, failure()), Instant::now())
            .unwrap();
        assert!(result.unwrap_err().contains("boom"));
    }
}
