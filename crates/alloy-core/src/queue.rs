//! Job bookkeeping of the master, free of network code.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use uuid::Uuid;

use crate::environment::{Environment, hash};
use crate::protocol::{
    Engine, FailReason, Heartbeat, JobRequest, JobResponse, Outcome, Resources, WorkRequest,
    from_text,
};

/// How many times a job may fail or lose its worker before giving up.
const MAX_ATTEMPTS: u32 = 3;
/// How long a worker is not offered a kind of job that it refused.
const REFUSAL_TIME: Duration = Duration::from_secs(10 * 60);
/// The same, when the cause of the refusal may be gone soon.
const RETRY_TIME: Duration = Duration::from_secs(15);
/// A worker that has not asked for work for this long is considered gone.
const WORKER_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a guest gets a check in place of a new job, after its first one.
const CHECK_ONE_IN: u128 = 10;
/// How many finished jobs of each kind wait to become checks.
const MAX_BAITS: usize = 16;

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
    /// Name of that worker, if it is a guest.
    pub guest: Option<String>,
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
            guest: None,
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
    guest: bool,
    at: Instant,
}

/// A job that a machine of the owner finished: its input, and the hash of its
/// output. A guest that gets the same input must give the same output.
struct Bait {
    input: String,
    hash: String,
}

/// A bait that a guest is running. To the guest, it looks like any other job.
struct Check {
    guest: String,
    module: String,
    hash: String,
    lease: Duration,
    deadline: Instant,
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
    /// Finished jobs to check guests with, by kind. Guests only get the kinds here.
    baits: HashMap<Kind, Vec<Bait>>,
    /// Checks that guests are running, by job.
    checks: HashMap<String, Check>,
    /// Sessions of the guests that got a check already.
    checked: HashSet<String>,
    /// Why this master gives no more jobs, if that is so.
    stopped: Option<String>,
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
    ///
    /// `guest` is the name of the worker if it is a guest. Its first job, and one
    /// in every few after that, is a check: a job that a machine of the owner
    /// finished before, which must give the same output.
    pub fn take(
        &mut self,
        work: &WorkRequest,
        guest: Option<&str>,
        now: Instant,
    ) -> Option<JobRequest> {
        let first = !self.checked.contains(&work.session);
        let check = first || Uuid::new_v4().as_u128().is_multiple_of(CHECK_ONE_IN);
        self.hand_out(work, guest, now, check)
    }

    fn hand_out(
        &mut self,
        work: &WorkRequest,
        guest: Option<&str>,
        now: Instant,
        check: bool,
    ) -> Option<JobRequest> {
        if self.stopped.is_some() {
            return None;
        }
        let seen = SeenWorker {
            limits: work.limits,
            allow_install: work.allow_install,
            engines: work.engines.clone(),
            guest: guest.is_some(),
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
        let pending = &self.pending;
        self.baits
            .retain(|kind, _| pending.iter().any(|(other, _)| other == kind));

        let (group, position) =
            self.pending
                .iter()
                .enumerate()
                .find_map(|(group, (kind, ids))| {
                    if !kind.can_run_on(&work.free, work.allow_install, &work.engines)
                        || self.refused(&work.session, kind, now)
                        || (guest.is_some() && !self.baits.contains_key(kind))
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
        if let Some(guest) = guest
            && check
            && let Some(request) = self.check(group, position, guest, now)
        {
            self.checked.insert(work.session.clone());
            return Some(request);
        }
        let id = self.pending[group].1.remove(position)?;
        let job = self.jobs.get_mut(&id)?;
        job.request.attempt += 1;
        job.holder = Some(work.session.clone());
        job.guest = guest.map(str::to_string);
        job.deadline = Some(job.lease_end(now));
        Some(job.request.clone())
    }

    /// Makes a check for a guest, in place of the pending job at that position.
    /// It differs from that job only in its input, so the guest cannot tell.
    fn check(
        &mut self,
        group: usize,
        position: usize,
        guest: &str,
        now: Instant,
    ) -> Option<JobRequest> {
        let (kind, ids) = &self.pending[group];
        let mut request = self.jobs.get(&ids[position])?.request.clone();
        // Each bait is used once: a guest that saw an input twice would know.
        let bait = self.baits.get_mut(kind)?.pop()?;
        request.job_id = Uuid::new_v4().to_string();
        request.attempt = 1;
        request.inputs.clear();
        request.inline_input = Some(bait.input);
        let lease = Duration::from_millis(request.lease_ms);
        let check = Check {
            guest: guest.into(),
            module: request.module.clone(),
            hash: bait.hash,
            lease,
            deadline: now + lease,
        };
        self.checks.insert(request.job_id.clone(), check);
        Some(request)
    }

    /// Keeps a job that a machine of the owner finished, to check guests with.
    // shortcut: only jobs whose input travels inside the message become baits.
    // Keep the input objects of the others if batches of big inputs need guests.
    pub fn add_bait(&mut self, request: &JobRequest, output: &[u8]) {
        let (Engine::Wasm, Some(input)) = (request.engine, &request.inline_input) else {
            return;
        };
        let baits = self.baits.entry(Kind::of(request)).or_default();
        if baits.len() == MAX_BAITS {
            baits.remove(0);
        }
        baits.push(Bait {
            input: input.clone(),
            hash: hash(output),
        });
    }

    /// Records the answer of a guest to a check. Returns whether the guest is
    /// honest as far as this answer tells, or `None` if the job is not a check.
    pub fn finish_check(&mut self, response: &JobResponse, guest: Option<&str>) -> Option<bool> {
        let check = self.checks.get(&response.job_id)?;
        // Another guest cannot answer in its place.
        if guest != Some(check.guest.as_str()) {
            return Some(true);
        }
        let check = self.checks.remove(&response.job_id)?;
        // A job can fail on a machine without anyone's fault.
        let Outcome::Success {
            data: Some(text), ..
        } = &response.outcome
        else {
            return Some(true);
        };
        Some(from_text(text).is_ok_and(|output| hash(&output) == check.hash))
    }

    /// Whether the guest has a job that needs the object.
    pub fn guest_reads(&self, guest: &str, object: &str) -> bool {
        let of_jobs = self.jobs.values().any(|job| {
            job.guest.as_deref() == Some(guest)
                && job.deadline.is_some()
                && (job.request.module == object || job.request.inputs.iter().any(|i| i == object))
        });
        let mut checks = self.checks.values();
        of_jobs || checks.any(|check| check.guest == guest && check.module == object)
    }

    /// Ends every job with an error, and gives no more jobs.
    pub fn stop(&mut self, error: &str) -> Vec<Finished> {
        self.stopped = Some(error.into());
        self.pending.clear();
        self.checks.clear();
        let jobs = self.jobs.drain();
        jobs.map(|(_, job)| (job, Err(error.into()))).collect()
    }

    /// Why this master gives no more jobs, if that is so.
    pub fn stopped(&self) -> Option<&str> {
        self.stopped.as_deref()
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
        let workers = &self.workers;
        self.checked.retain(|session| workers.contains_key(session));

        let stuck = self.pending.iter().filter(|(kind, _)| {
            !self.workers.iter().any(|(session, worker)| {
                kind.can_run_on(&worker.limits, worker.allow_install, &worker.engines)
                    && !self.refused(session, kind, now)
                    && (!worker.guest || self.baits.contains_key(kind))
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
        if self.workers.values().any(|worker| worker.guest) {
            text += ". Guests only get the kind of job that a machine of yours has finished";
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
        if let Some(check) = self.checks.get_mut(&heartbeat.job_id) {
            check.deadline = now + check.lease;
            return Some(true);
        }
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
        self.jobs.contains_key(job_id) || self.checks.contains_key(job_id)
    }

    /// Records a response. Returns the job if it is over.
    ///
    /// `guest` is the name of the worker if it is a guest. A guest only answers
    /// for a job that it has, and with the output inside the message.
    pub fn finish(
        &mut self,
        response: JobResponse,
        guest: Option<&str>,
        now: Instant,
    ) -> Option<Finished> {
        // Unknown jobs are duplicates or belong to another master.
        let job = self.jobs.get(&response.job_id)?;
        if guest.is_some() && job.guest.as_deref() != guest {
            return None;
        }
        match response.outcome {
            Outcome::Success { data: None, .. } if guest.is_some() => {
                let error = "a guest must send the output inside the message";
                self.fail(&response.job_id, error.into())
            }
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
        self.checks.retain(|_, check| check.deadline > now);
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
    use crate::protocol::{EnvironmentRef, PROTOCOL, to_text};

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
            queue
                .take(&worker("first", NEEDED), None, start)
                .unwrap()
                .attempt,
            1
        );
        assert!(queue.take(&worker("first", NEEDED), None, start).is_none());

        assert!(queue.expire(start + LEASE).is_empty());
        assert_eq!(
            queue
                .take(&worker("first", NEEDED), None, start + LEASE)
                .unwrap()
                .attempt,
            2
        );

        // The first worker was only slow. Its result counts, the second does not.
        assert!(
            queue
                .finish(response(1, success()), None, Instant::now())
                .is_some()
        );
        assert!(
            queue
                .finish(response(2, success()), None, Instant::now())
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
        assert!(
            queue
                .take(&worker("first", little_ram), None, now)
                .is_none()
        );
        assert!(queue.take(&worker("first", NEEDED), None, now).is_some());
    }

    #[test]
    fn refused_job_goes_to_another_worker_without_using_an_attempt() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        let (first, second) = (worker("first", NEEDED), worker("second", NEEDED));
        for attempt in 1..=MAX_ATTEMPTS + 1 {
            let later = now + REFUSAL_TIME * (attempt - 1);
            assert!(queue.take(&first, None, later).is_some());
            let rejected = Outcome::Rejected {
                error: "no python".into(),
                transient: false,
            };
            assert!(
                queue
                    .finish(response(attempt, rejected), None, later)
                    .is_none()
            );
            assert!(queue.take(&first, None, later).is_none());
        }
        let later = now + REFUSAL_TIME * MAX_ATTEMPTS;
        assert!(queue.stuck(later).unwrap().contains("no python"));
        assert!(queue.take(&second, None, later).is_some());
        assert!(queue.stuck(later).is_none());
    }

    #[test]
    fn worker_with_a_passing_problem_gets_the_job_again_soon() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        let first = worker("first", NEEDED);
        queue.take(&first, None, now);
        let rejected = Outcome::Rejected {
            error: "the download stalled".into(),
            transient: true,
        };
        assert!(queue.finish(response(1, rejected), None, now).is_none());
        assert!(queue.take(&first, None, now + RETRY_TIME / 2).is_none());
        assert_eq!(
            queue.take(&first, None, now + RETRY_TIME).unwrap().attempt,
            2
        );
    }

    #[test]
    fn reports_jobs_that_no_worker_can_run() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        assert!(queue.stuck(now).unwrap().contains("0 workers"));
        // A busy worker will have room later.
        let mut busy = worker("first", NEEDED);
        busy.free = Resources::default();
        queue.take(&busy, None, now);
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
        assert!(queue.take(&worker("first", NEEDED), None, now).is_none());
        assert!(queue.take(&worker("second", with_gpu), None, now).is_some());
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
        assert!(queue.take(&node, None, now).is_none());
        assert!(queue.stuck(now).unwrap().contains("wasm engine"));
        node.engines = vec![Engine::Wasm];
        assert_eq!(queue.take(&node, None, now).unwrap().engine, Engine::Wasm);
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
        assert!(queue.take(&node, None, now).is_none());
        assert!(queue.stuck(now).unwrap().contains("allow_install"));
        node.allow_install = true;
        assert!(queue.take(&node, None, now).is_some());
    }

    #[test]
    fn exceeding_the_declared_resources_or_time_is_final() {
        for reason in [FailReason::ResourceLimitExceeded, FailReason::Timeout] {
            let (mut queue, _receiver) = queue_with_job();
            queue.take(&worker("first", NEEDED), None, Instant::now());
            let outcome = Outcome::Failed {
                reason,
                error: String::new(),
            };
            assert!(
                queue
                    .finish(response(1, outcome), None, Instant::now())
                    .is_some()
            );
        }
    }

    #[test]
    fn heartbeat_keeps_the_job() {
        let (mut queue, _receiver) = queue_with_job();
        let start = Instant::now();
        queue.take(&worker("first", NEEDED), None, start);
        let heartbeat = Heartbeat {
            job_id: "a".into(),
            attempt: 1,
        };
        assert_eq!(queue.renew(&heartbeat, start + LEASE / 2), Some(true));
        queue.expire(start + LEASE);
        assert!(
            queue
                .take(&worker("first", NEEDED), None, start + LEASE)
                .is_none()
        );
    }

    #[test]
    fn heartbeat_of_a_job_that_is_not_wanted_is_told_so() {
        let (mut queue, receiver) = queue_with_job();
        let start = Instant::now();
        queue.take(&worker("first", NEEDED), None, start);
        let heartbeat = |job_id: &str, attempt| Heartbeat {
            job_id: job_id.into(),
            attempt,
        };
        assert_eq!(queue.renew(&heartbeat("of another master", 1), start), None);

        // The worker was too slow, and the job went to another one.
        queue.expire(start + LEASE);
        queue.take(&worker("second", NEEDED), None, start + LEASE);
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
        queue.take(&busy, None, now);

        queue.take(&first, None, now);
        assert!(queue.finish(response(1, failure()), None, now).is_none());
        assert!(queue.take(&first, None, now).is_none());
        assert_eq!(queue.take(&second, None, now).unwrap().attempt, 2);

        // When all of them failed, or the others left, any worker may try again.
        let mut failed = response(2, failure());
        failed.session = "second".into();
        assert!(queue.finish(failed, None, now).is_none());
        assert!(queue.take(&first, None, now).is_some());
        assert!(queue.finish(response(3, failure()), None, now).is_some());

        let (mut queue, _receiver) = queue_with_job();
        queue.take(&busy, None, now);
        queue.take(&first, None, now);
        assert!(queue.finish(response(1, failure()), None, now).is_none());
        assert!(queue.take(&first, None, now + WORKER_TIMEOUT).is_some());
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
        while queue.take(&worker("first", NEEDED), None, start).is_some() {}
        // Looking at every job each time took about a thousand times longer.
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(queue.jobs.values().all(|job| job.deadline.is_some()));
    }

    #[test]
    fn result_that_arrives_twice_counts_once() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        queue.take(&worker("first", NEEDED), None, now);
        for _ in 0..MAX_ATTEMPTS {
            assert!(queue.has("a"));
            assert!(queue.finish(response(1, failure()), None, now).is_none());
        }
        assert_eq!(queue.jobs["a"].failures, 1);
    }

    #[test]
    fn gives_up_after_the_last_attempt() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        for attempt in 1..MAX_ATTEMPTS {
            queue.take(&worker("first", NEEDED), None, now);
            assert!(
                queue
                    .finish(response(attempt, failure()), None, Instant::now())
                    .is_none()
            );
        }
        queue.take(&worker("first", NEEDED), None, now);
        // A late failure of an old attempt does not count.
        assert!(
            queue
                .finish(response(1, failure()), None, Instant::now())
                .is_none()
        );
        let (_, result) = queue
            .finish(response(MAX_ATTEMPTS, failure()), None, Instant::now())
            .unwrap();
        assert!(result.unwrap_err().contains("boom"));
    }

    /// Two jobs for a guest and a machine of the owner, which both run them.
    fn queue_for_guests() -> (
        Queue,
        WorkRequest,
        WorkRequest,
        mpsc::UnboundedReceiver<Delivery>,
    ) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut queue = Queue::default();
        for id in ["a", "b"] {
            let request = JobRequest {
                protocol: PROTOCOL,
                job_id: id.into(),
                attempt: 0,
                engine: Engine::Wasm,
                module: "module".into(),
                environment: None,
                inputs: vec![],
                inline_input: Some(format!("input of {id}")),
                resources: NEEDED,
                timeout_ms: 0,
                lease_ms: LEASE.as_millis() as u64,
            };
            queue.push(Job::new(request, 0, sender.clone(), None));
        }
        let mut mine = worker("mine", NEEDED);
        mine.engines = vec![Engine::Wasm];
        let mut guest = worker("bob 1", NEEDED);
        guest.engines = vec![Engine::Wasm];
        (queue, mine, guest, receiver)
    }

    fn answer(job_id: &str, output: &[u8]) -> JobResponse {
        let outcome = Outcome::Success {
            output: String::new(),
            data: Some(to_text(output)),
        };
        JobResponse {
            job_id: job_id.into(),
            ..response(1, outcome)
        }
    }

    /// A machine of the owner runs the first job, which becomes a bait.
    fn finish_first_job(queue: &mut Queue, mine: &WorkRequest, now: Instant) {
        let first = queue.take(mine, None, now).unwrap();
        let (job, _) = queue.finish(answer("a", b"right"), None, now).unwrap();
        assert!(job.guest.is_none());
        queue.add_bait(&first, b"right");
    }

    #[test]
    fn guest_waits_for_a_job_that_a_machine_of_the_owner_finished() {
        let (mut queue, mine, guest, _receiver) = queue_for_guests();
        let now = Instant::now();
        assert!(queue.hand_out(&guest, Some("bob"), now, false).is_none());
        assert!(queue.stuck(now).unwrap().contains("Guests only get"));

        finish_first_job(&mut queue, &mine, now);
        let job = queue.hand_out(&guest, Some("bob"), now, false).unwrap();
        assert_eq!(job.job_id, "b");
    }

    #[test]
    fn check_looks_like_a_job_and_catches_a_wrong_output() {
        let (mut queue, mine, guest, _receiver) = queue_for_guests();
        let now = Instant::now();
        finish_first_job(&mut queue, &mine, now);

        let check = queue.hand_out(&guest, Some("bob"), now, true).unwrap();
        assert!(check.job_id != "a" && check.job_id != "b");
        assert_eq!(check.inline_input.as_deref(), Some("input of a"));
        assert_eq!((check.attempt, check.module.as_str()), (1, "module"));
        // The job that the guest did not get is still there for the others.
        assert!(queue.has(&check.job_id) && queue.guest_reads("bob", "module"));
        let heartbeat = Heartbeat {
            job_id: check.job_id.clone(),
            attempt: 1,
        };
        assert_eq!(queue.renew(&heartbeat, now), Some(true));

        // Nobody else can answer for the guest, and a failure proves nothing.
        let right = answer(&check.job_id, b"right");
        assert_eq!(queue.finish_check(&right, Some("eve")), Some(true));
        assert_eq!(queue.finish_check(&right, Some("bob")), Some(true));
        assert_eq!(queue.finish_check(&right, Some("bob")), None);
        assert!(!queue.guest_reads("bob", "module"));

        // Each bait is used once, so the next check waits for another one.
        let job = queue.hand_out(&guest, Some("bob"), now, true).unwrap();
        assert_eq!(job.job_id, "b");
    }

    #[test]
    fn wrong_output_of_a_check_is_caught() {
        let (mut queue, mine, guest, _receiver) = queue_for_guests();
        let now = Instant::now();
        finish_first_job(&mut queue, &mine, now);
        let check = queue.hand_out(&guest, Some("bob"), now, true).unwrap();
        let wrong = answer(&check.job_id, b"wrong");
        assert_eq!(queue.finish_check(&wrong, Some("bob")), Some(false));

        // After that, the master ends its jobs and gives no more.
        let stopped = queue.stop("stopped");
        assert_eq!(stopped.len(), 1);
        assert!(stopped[0].1.as_ref().is_err_and(|error| error == "stopped"));
        assert_eq!(queue.stopped(), Some("stopped"));
        assert!(queue.take(&mine, None, now).is_none());
    }

    #[test]
    fn guest_answers_only_for_its_jobs_and_inside_the_message() {
        let (mut queue, mine, guest, _receiver) = queue_for_guests();
        let now = Instant::now();
        finish_first_job(&mut queue, &mine, now);
        let job = queue.hand_out(&guest, Some("bob"), now, false).unwrap();
        assert!(queue.guest_reads("bob", "module") && !queue.guest_reads("eve", "module"));

        let from_eve = queue.finish(answer("b", b"forged"), Some("eve"), now);
        assert!(from_eve.is_none() && queue.has("b"));
        // Only the machines of the owner may put outputs in the store.
        let in_store = JobResponse {
            job_id: "b".into(),
            ..response(job.attempt, success())
        };
        assert!(queue.finish(in_store, Some("bob"), now).is_none());
        let again = queue.hand_out(&mine, None, now, false).unwrap();
        assert_eq!((again.job_id.as_str(), again.attempt), ("b", 2));
        // The job went to another machine, so the guest no longer answers for it.
        assert!(
            queue
                .finish(answer("b", b"late"), Some("bob"), now)
                .is_none()
        );
        let (job, _) = queue.finish(answer("b", b"right"), None, now).unwrap();
        assert_eq!(job.worker.as_deref(), Some("first"));
    }
}
