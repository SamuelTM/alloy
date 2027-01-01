//! Job bookkeeping of the master, free of network code.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use uuid::Uuid;

use crate::environment::{Environment, hash};
use crate::protocol::{
    Engine, FIRST_PRIORITY, FailReason, Heartbeat, JobRequest, JobResponse, Outcome, Resources,
    WorkRequest, from_text, stop_subject,
};

/// How many times a job may fail or lose its worker before giving up.
const MAX_ATTEMPTS: u32 = 3;
/// How long a worker is not offered a kind of job that it refused.
const REFUSAL_TIME: Duration = Duration::from_secs(10 * 60);
/// The same, when the cause of the refusal may be gone soon.
const RETRY_TIME: Duration = Duration::from_secs(15);
/// How much longer than the time limit of a job a guest may have it, since it downloads
/// what the job needs first.
const GUEST_EXTRA_TIME: Duration = Duration::from_secs(5 * 60);
/// A worker that has not asked for work for this long is considered gone.
const WORKER_TIMEOUT: Duration = Duration::from_secs(10);
/// How many kinds of job have their running times and sizes kept, and how many of each.
const KINDS_KEPT: usize = 64;
const RUNS_KEPT: usize = 101;
/// How many jobs of a kind must end before the others get the RAM that those used.
const SIZES_NEEDED: usize = 5;

#[derive(Clone, Debug)]
pub struct JobOptions {
    /// Reuse the outputs of equal jobs, and store outputs for later batches.
    pub resume: bool,
    pub environment: Option<Environment>,
    pub resources: Resources,
    pub timeout: Duration,
    pub lease: Duration,
    /// Whether an idle node runs a job that another node has, in case it ends first.
    pub copies: bool,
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
    /// Whether the output comes from a machine of the owner, or from two guests
    /// that gave the same one. The output of one guest alone may be wrong.
    pub confirmed: bool,
    /// Whether an idle machine may run the job as well, in case it ends first.
    pub copies: bool,
    failures: u32,
    /// How many runs stopped with less RAM than it declared, see `Queue::sized`.
    outgrew: usize,
    /// The last failure, for when the job gives up.
    error: String,
    /// When the current worker got the job.
    started: Option<Instant>,
    /// Session of the worker that has the job, or had it last.
    holder: Option<String>,
    /// Name of that worker, if it is a guest.
    guest: Option<String>,
    /// Where the job failed, see `tried_as`.
    failed_on: Vec<String>,
    /// When the current worker is considered lost. `None` if no worker has the job.
    deadline: Option<Instant>,
    /// Whether the job waits in `pending` for a worker.
    queued: bool,
    /// Outputs that wait for the output of another machine.
    answers: Vec<Answer>,
    /// Who else runs the job, if a guest runs it.
    check: Option<Check>,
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
            confirmed: false,
            copies: false,
            failures: 0,
            outgrew: 0,
            error: String::new(),
            started: None,
            holder: None,
            guest: None,
            failed_on: Vec::new(),
            deadline: None,
            queued: false,
            answers: Vec::new(),
            check: None,
        }
    }

    fn held_by_guest(&self) -> bool {
        self.deadline.is_some() && self.guest.is_some()
    }

    fn needs(&self, object: &str) -> bool {
        self.request.module == object || self.request.inputs.iter().any(|input| input == object)
    }

    /// Whether a run took longer than its worker lets it. A guest may not stop it.
    fn overdue(&self, started: Option<Instant>, now: Instant) -> bool {
        let limit = Duration::from_millis(self.request.timeout_ms) + GUEST_EXTRA_TIME;
        started.is_some_and(|started| now.saturating_duration_since(started) > limit)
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
            resources: request.declared(),
        }
    }

    fn with_ram(mut self, ram_mb: u64) -> Self {
        self.resources.ram_mb = ram_mb;
        self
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
    /// Its name, if it is a guest.
    guest: Option<String>,
    priority: u8,
    at: Instant,
}

/// Who runs a job as well, when a guest runs it. The two outputs must be equal.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Check {
    /// Another guest. Neither knows about the other.
    Guest,
    /// A machine of the owner, whose output is the right one.
    Owner,
}

/// An output that waits for the output of another machine.
struct Answer {
    /// Name of the guest that gave it. `None` for a machine of the owner.
    guest: Option<String>,
    worker: String,
    /// Hash of the output. `None` if it is in the store, or cannot be read: such an
    /// output is equal to no other. Workers only store what does not fit in a
    /// message, and guests cannot store, so equal outputs travel the same way.
    hash: Option<String>,
    stored: Stored,
}

/// The second run of a job. To the worker, it looks like any other job.
struct Second {
    job: String,
    session: String,
    guest: Option<String>,
    /// Whether nobody needs it: an idle machine runs the job in case it ends first.
    copy: bool,
    /// The RAM that it got, which may be less than the job declared.
    ram_mb: u64,
    started: Instant,
    lease: Duration,
    deadline: Instant,
}

/// The run of a guest whose job is over, because a machine of the owner gave the
/// output. The guest goes on, and what it answers is compared with that output.
struct Judged {
    guest: String,
    hash: Option<String>,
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
    /// Jobs that may wait for a second run, the oldest first.
    unconfirmed: VecDeque<String>,
    /// Second runs that workers have, by the job id that the worker knows.
    seconds: HashMap<String, Second>,
    /// Share of the jobs of guests that a machine of the owner runs as well.
    owner_checks: f64,
    /// Guests that gave a wrong output, until `caught` returns them.
    caught: Vec<String>,
    /// Runs of guests that go on after their job, by the job id that the worker knows.
    judged: HashMap<String, Judged>,
    /// Runs that nobody waits for, by the same id, and when to forget each one.
    /// Their workers are told to stop.
    unwanted: HashMap<String, Instant>,
    /// Subjects that tell those workers so, until `stops` returns them.
    stops: Vec<String>,
    /// How long the last jobs of each kind ran, the kind that ended last at the end.
    durations: Vec<(Kind, Vec<Duration>)>,
    /// The RAM that they used, in MB, except for those of guests, which may lie.
    sizes: Vec<(Kind, Vec<u64>)>,
    /// Why this master gives no more jobs, if that is so.
    stopped: Option<String>,
}

impl Queue {
    /// `owner_checks` is the share of the jobs of guests that a machine of the
    /// owner runs as well, from 0 to 1.
    pub fn new(owner_checks: f64) -> Self {
        Self {
            owner_checks,
            ..Self::default()
        }
    }

    pub fn push(&mut self, job: Job) {
        let id = job.request.job_id.clone();
        self.pending_of(Kind::of(&job.request))
            .push_back(id.clone());
        self.jobs.insert(
            id,
            Job {
                queued: true,
                ..job
            },
        );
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
        let waits = |job: &Job| job.queued && !job.sender.is_closed();
        // An idle worker may also get a copy of a job that another one has.
        let copied = |job: &Job| job.copies && job.deadline.is_some() && !job.sender.is_closed();
        ids.any(|id| self.jobs.get(id).is_some_and(waits))
            || (self.unconfirmed.iter()).any(|id| self.needs_second(id).is_some())
            || self.jobs.values().any(copied)
    }

    /// Picks the first job that the worker can run now, and starts its lease.
    // shortcut: small jobs can keep a big one waiting forever,
    // reserve nodes for big jobs if that happens in practice.
    ///
    /// `guest` is the name of the worker if it is a guest. Another machine runs
    /// the job of a guest as well, and the two outputs must be equal: another
    /// guest if there is one, and a machine of the owner for a share of the jobs.
    pub fn take(
        &mut self,
        work: &WorkRequest,
        guest: Option<&str>,
        now: Instant,
    ) -> Option<JobRequest> {
        let draw = (Uuid::new_v4().as_u128() % 1_000_000) as f64 / 1_000_000.0;
        self.hand_out(work, guest, now, draw < self.owner_checks)
    }

    /// `by_owner` is whether a machine of the owner runs the job as well, if the
    /// worker is a guest and gets a new job.
    fn hand_out(
        &mut self,
        work: &WorkRequest,
        guest: Option<&str>,
        now: Instant,
        by_owner: bool,
    ) -> Option<JobRequest> {
        if self.stopped.is_some() {
            return None;
        }
        let seen = SeenWorker {
            limits: work.limits,
            allow_install: work.allow_install,
            engines: work.engines.clone(),
            guest: guest.map(str::to_string),
            priority: work.priority,
            at: now,
        };
        self.workers.insert(work.session.clone(), seen);

        // Forget finished jobs, and batches that nobody is reading anymore. Only the
        // front of each kind is checked, so that this does not grow with the queue.
        for (_, ids) in &mut self.pending {
            while let Some(id) = ids.front() {
                match self.jobs.get(id) {
                    Some(job) if !job.queued => {}
                    Some(job) if !job.sender.is_closed() => break,
                    Some(_) => drop(self.jobs.remove(id)),
                    None => {}
                }
                ids.pop_front();
            }
        }
        self.pending.retain(|(_, ids)| !ids.is_empty());

        // A job that a guest has already comes first: its output waits for this.
        if let Some(request) = self.second_run(work, guest, now) {
            return Some(request);
        }
        let found = self
            .pending
            .iter()
            .enumerate()
            .find_map(|(group, (kind, ids))| {
                let kind = self.sized(kind);
                if !kind.can_run_on(&work.free, work.allow_install, &work.engines)
                    || self.refused(&work.session, &kind, now)
                {
                    return None;
                }
                let wanted = |id: &String| {
                    self.jobs.get(id).is_some_and(|job| {
                        job.queued
                            && !self.better_elsewhere(
                                job,
                                &kind,
                                tried_as(&work.session, guest),
                                now,
                            )
                            && !guest.is_some_and(|guest| self.took_part(id, job, guest))
                    })
                };
                Some((group, ids.iter().position(wanted)?, kind.resources.ram_mb))
            });
        let Some((group, position, ram_mb)) = found else {
            return self.copy_run(work, guest, now);
        };
        let id = self.pending[group].1.remove(position)?;
        let check = match guest {
            Some(_) if by_owner => Some(Check::Owner),
            Some(guest) if self.other_guest(&id, guest, now) => Some(Check::Guest),
            _ => None,
        };
        let job = self.jobs.get_mut(&id)?;
        job.request.attempt += 1;
        give_ram(&mut job.request, ram_mb);
        job.holder = Some(work.session.clone());
        job.guest = guest.map(str::to_string);
        job.deadline = Some(job.lease_end(now));
        job.started = Some(now);
        job.queued = false;
        // A job that came back keeps the check that it had.
        job.check = job.check.or(check);
        let request = job.request.clone();
        self.wait_for_second(&id);
        Some(request)
    }

    /// Whether the guest ran or runs the job. Its second output would prove nothing.
    fn took_part(&self, id: &str, job: &Job, guest: &str) -> bool {
        let is_guest = |name: &Option<String>| name.as_deref() == Some(guest);
        job.answers.iter().any(|answer| is_guest(&answer.guest))
            || (job.deadline.is_some() && is_guest(&job.guest))
            || (self.seconds.values()).any(|second| second.job == id && is_guest(&second.guest))
    }

    /// Whether the guest may run a job that another guest has, to check it.
    fn can_check(&self, id: &str, job: &Job, guest: &str) -> bool {
        !self.took_part(id, job, guest) && !job.failed_on.iter().any(|failed| failed == guest)
    }

    /// Whether a guest other than `guest` is there to run the job as well.
    fn other_guest(&self, id: &str, guest: &str, now: Instant) -> bool {
        let Some(job) = self.jobs.get(id) else {
            return false;
        };
        let kind = self.sized(&Kind::of(&job.request));
        self.workers.values().any(|worker| {
            worker.at + WORKER_TIMEOUT > now
                && kind.can_run_on(&worker.limits, worker.allow_install, &worker.engines)
                && (worker.guest.as_deref())
                    .is_some_and(|other| other != guest && self.can_check(id, job, other))
        })
    }

    /// Whether the job needs a second run that no worker has yet.
    fn needs_second(&self, id: &str) -> Option<Check> {
        let job = self.jobs.get(id)?;
        let from_owner = |answer: &Answer| answer.guest.is_none();
        if job.queued
            || job.sender.is_closed()
            || job.answers.iter().any(from_owner)
            // A machine of the owner runs it, and its output will be the right one.
            || (job.deadline.is_some() && job.guest.is_none())
            || self.seconds.values().any(|second| second.job == id)
        {
            return None;
        }
        let guests = job.answers.len() + usize::from(job.held_by_guest());
        match job.check? {
            Check::Guest if guests != 1 => None,
            check => Some(check),
        }
    }

    /// Puts the job in the line for a second run, if it needs one.
    fn wait_for_second(&mut self, id: &str) {
        let waits = self.unconfirmed.iter().any(|other| other == id);
        if !waits && self.needs_second(id).is_some() {
            self.unconfirmed.push_back(id.into());
        }
    }

    /// Gives the worker the second run of a job that a guest has or had.
    fn second_run(
        &mut self,
        work: &WorkRequest,
        guest: Option<&str>,
        now: Instant,
    ) -> Option<JobRequest> {
        let waiting = std::mem::take(&mut self.unconfirmed);
        self.unconfirmed = (waiting.into_iter())
            .filter(|id| self.needs_second(id).is_some())
            .collect();
        let fits = |id: &String| {
            let job = &self.jobs[id];
            let kind = self.sized(&Kind::of(&job.request));
            kind.can_run_on(&work.free, work.allow_install, &work.engines)
                && !self.refused(&work.session, &kind, now)
                && match (self.needs_second(id), guest) {
                    (Some(Check::Owner), None) => true,
                    (Some(Check::Guest), Some(guest)) => self.can_check(id, job, guest),
                    _ => false,
                }
        };
        let position = self.unconfirmed.iter().position(fits)?;
        let id = self.unconfirmed.remove(position)?;
        self.start_second(id, work, guest, now, false)
    }

    /// Gives an idle machine of the owner a job that another worker has. The output
    /// that comes first counts. A guest gets no copy, since what it gives alone may
    /// be wrong.
    ///
    /// Late jobs come first, the one that started first before the others. A
    /// machine of the first priority then gets any job that no such machine has,
    /// even one that has a copy already.
    fn copy_run(
        &mut self,
        work: &WorkRequest,
        guest: Option<&str>,
        now: Instant,
    ) -> Option<JobRequest> {
        if guest.is_some() {
            return None;
        }
        let fits = |(_, job): &(&String, &Job)| {
            let wanted = job.copies
                && job.deadline.is_some()
                && !job.sender.is_closed()
                // Never on the machine that has it, or where it failed.
                && job.holder.as_deref() != Some(&work.session)
                && !job.failed_on.contains(&work.session);
            wanted && {
                let kind = self.sized(&Kind::of(&job.request));
                kind.can_run_on(&work.free, work.allow_install, &work.engines)
                    && !self.refused(&work.session, &kind, now)
            }
        };
        let late = |(id, job): &(&String, &Job)| {
            let age = (job.started).map(|started| now.saturating_duration_since(started));
            !self.seconds.values().any(|second| second.job == **id)
                && age.is_some_and(|age| self.late(&Kind::of(&job.request), age))
        };
        let jobs = || self.jobs.iter().filter(fits);
        let (id, _) = (jobs().filter(late).min_by_key(|(_, job)| job.started)).or_else(|| {
            // A job in line that needs more than what is free now would wait
            // forever if copies kept the machine busy.
            let in_line = self.pending.iter().any(|(kind, _)| {
                let kind = self.sized(kind);
                kind.can_run_on(&work.limits, work.allow_install, &work.engines)
                    && !self.refused(&work.session, &kind, now)
            });
            if work.priority != FIRST_PRIORITY || in_line {
                return None;
            }
            // The job that started last has the most left to do.
            jobs()
                .filter(|(id, job)| !self.on_first_priority(id, job))
                .max_by_key(|(_, job)| job.started)
        })?;
        self.start_second(id.clone(), work, None, now, true)
    }

    /// Whether a machine of the first priority runs the job. A guest is never one,
    /// whatever it says.
    fn on_first_priority(&self, id: &str, job: &Job) -> bool {
        let is_first = |session: &String| {
            self.workers
                .get(session)
                .is_some_and(|worker| worker.guest.is_none() && worker.priority == FIRST_PRIORITY)
        };
        job.holder.as_ref().is_some_and(is_first)
            || (self.seconds.values()).any(|second| second.job == id && is_first(&second.session))
    }

    /// Whether a job that has run for `age` takes one and a half times as long as
    /// most jobs of its kind. Any job is, while none of its kind has ended.
    fn late(&self, kind: &Kind, age: Duration) -> bool {
        let times = self.durations.iter().find(|(other, _)| other == kind);
        times.is_none_or(|(_, times)| {
            let mut times = times.clone();
            times.sort();
            // Jobs that start together end close together. A copy made when most
            // have ended would start a moment before its job ends.
            age >= times[times.len() / 2] * 3 / 2
        })
    }

    /// The kind, with the RAM that its next job gets. That is what the last ones used
    /// and a tenth more, if they are enough and used about the same, so that more jobs
    /// fit in each machine. Otherwise it is what the job declared.
    ///
    /// A job that stopped with less than it declared counts as one that used all of it,
    /// until it is known what it used. So the next ones get all of it until then.
    fn sized(&self, kind: &Kind) -> Kind {
        let declared = kind.resources.ram_mb;
        let sizes = self.sizes.iter().find(|(other, _)| other == kind);
        let sizes = sizes.map_or(&[][..], |(_, sizes)| sizes);
        let ram_mb = match (sizes.iter().min(), sizes.iter().max()) {
            (Some(least), Some(most)) if sizes.len() >= SIZES_NEEDED && most * 2 <= least * 3 => {
                declared.min((most * 11).div_ceil(10))
            }
            _ => declared,
        };
        kind.clone().with_ram(ram_mb)
    }

    /// Records that the job may need more RAM than others of its kind used.
    fn outgrew(&mut self, id: &str) {
        if let Some(job) = self.jobs.get_mut(id) {
            job.outgrew += 1;
            let kind = Kind::of(&job.request);
            let declared = kind.resources.ram_mb;
            record(&mut self.sizes, kind, declared);
        }
    }

    /// Records how long a run of the job took, and the RAM that it used.
    fn ended(&mut self, id: &str, time: Option<Duration>, used_mb: Option<u64>) {
        let Some(job) = self.jobs.get_mut(id) else {
            return;
        };
        let kind = Kind::of(&job.request);
        if let Some(used_mb) = used_mb {
            let declared = kind.resources.ram_mb;
            for _ in 0..std::mem::take(&mut job.outgrew) {
                if let Some((_, sizes)) = self.sizes.iter_mut().find(|(other, _)| *other == kind)
                    && let Some(position) = sizes.iter().position(|size| *size == declared)
                {
                    sizes.remove(position);
                }
            }
            record(&mut self.sizes, kind.clone(), used_mb.min(declared));
        }
        if let Some(time) = time {
            record(&mut self.durations, kind, time);
        }
    }

    fn start_second(
        &mut self,
        id: String,
        work: &WorkRequest,
        guest: Option<&str>,
        now: Instant,
        copy: bool,
    ) -> Option<JobRequest> {
        let mut request = self.jobs.get(&id)?.request.clone();
        // An id of its own, so that the two runs do not answer for each other.
        request.job_id = Uuid::new_v4().to_string();
        request.attempt = 1;
        let ram_mb = self.sized(&Kind::of(&request)).resources.ram_mb;
        give_ram(&mut request, ram_mb);
        let lease = Duration::from_millis(request.lease_ms);
        let second = Second {
            job: id,
            session: work.session.clone(),
            guest: guest.map(str::to_string),
            copy,
            ram_mb,
            started: now,
            lease,
            deadline: now + lease,
        };
        self.seconds.insert(request.job_id.clone(), second);
        Some(request)
    }

    /// Ends the job, and says what becomes of the workers that still run it. One
    /// that nobody waits for is told to stop. A guest goes on if `right` is the
    /// output of a machine of the owner, so that its own output is compared.
    fn end(&mut self, id: &str, right: Option<&Answer>) -> Option<Job> {
        let job = self.jobs.remove(id)?;
        let lease = Duration::from_millis(job.request.lease_ms);
        let first =
            (job.deadline).map(|deadline| (id.to_string(), job.guest.clone(), lease, deadline));
        let is_second = |(_, second): &(&String, &Second)| second.job == id;
        let ids: Vec<String> = (self.seconds.iter().filter(is_second))
            .map(|(run, _)| run.clone())
            .collect();
        let seconds = ids.into_iter().filter_map(|run| {
            let second = self.seconds.remove(&run)?;
            Some((run, second.guest, second.lease, second.deadline))
        });
        let runs: Vec<_> = first.into_iter().chain(seconds).collect();
        for (run, guest, lease, deadline) in runs {
            match (guest, right) {
                (Some(guest), Some(right)) if right.guest.is_none() => {
                    let hash = right.hash.clone();
                    let judged = Judged {
                        guest,
                        hash,
                        lease,
                        deadline,
                    };
                    self.judged.insert(run, judged);
                }
                (guest, _) => {
                    self.stops.push(stop_subject(guest.as_deref(), &run));
                    self.unwanted.insert(run, deadline);
                }
            }
        }
        Some(job)
    }

    /// Ends the job if its outputs say enough: a machine of the owner is right,
    /// and so are two guests that agree. Guests that are wrong go to `caught`.
    fn settle(&mut self, id: &str) -> Option<Finished> {
        let job = self.jobs.get(id)?;
        let hashes: Vec<_> = job.answers.iter().map(|answer| &answer.hash).collect();
        let from_owner = job.answers.iter().position(|answer| answer.guest.is_none());
        let chosen = match (from_owner, job.check, &hashes[..]) {
            (Some(position), _, _) => position,
            (None, None, [_, ..]) => 0,
            (None, Some(Check::Guest), [Some(first), Some(second), ..]) if first == second => 0,
            (None, Some(Check::Guest), [_, _, ..]) => {
                // The guests disagree, so a machine of the owner says who is right.
                self.jobs.get_mut(id)?.check = Some(Check::Owner);
                self.wait_for_second(id);
                return None;
            }
            _ => return None,
        };
        let answer = self.jobs.get_mut(id)?.answers.swap_remove(chosen);
        let mut job = self.end(id, Some(&answer))?;
        let wrong = |other: &&Answer| other.hash.is_none() || other.hash != answer.hash;
        if answer.guest.is_none() {
            let wrong = job.answers.iter().filter(wrong);
            self.caught
                .extend(wrong.filter_map(|other| other.guest.clone()));
        }
        job.confirmed = answer.guest.is_none() || job.check.is_some();
        job.worker = Some(answer.worker);
        Some((job, Ok(answer.stored)))
    }

    /// Guests that gave an output different from the one of a machine of the
    /// owner, since the last call.
    pub fn caught(&mut self) -> Vec<String> {
        std::mem::take(&mut self.caught)
    }

    /// Where to publish so that workers stop runs that nobody waits for, since the
    /// last call.
    pub fn stops(&mut self) -> Vec<String> {
        std::mem::take(&mut self.stops)
    }

    /// Whether the guest has a job that needs the object.
    pub fn guest_reads(&self, guest: &str, object: &str) -> bool {
        let is_guest = |name: &Option<String>| name.as_deref() == Some(guest);
        let first = |job: &Job| job.deadline.is_some() && is_guest(&job.guest);
        let needs = |id: &String| self.jobs.get(id).is_some_and(|job| job.needs(object));
        self.jobs
            .values()
            .any(|job| first(job) && job.needs(object))
            || (self.seconds.values()).any(|second| is_guest(&second.guest) && needs(&second.job))
    }

    /// Ends every job with an error, and gives no more jobs.
    pub fn stop(&mut self, error: &str) -> Vec<Finished> {
        self.stopped = Some(error.into());
        let held = self.jobs.iter().filter(|(_, job)| job.deadline.is_some());
        let held = held.map(|(id, job)| stop_subject(job.guest.as_deref(), id));
        let seconds = self.seconds.iter();
        let seconds = seconds.map(|(id, run)| stop_subject(run.guest.as_deref(), id));
        let judged = self.judged.iter();
        let judged = judged.map(|(id, run)| stop_subject(Some(&run.guest), id));
        self.stops.extend(held.chain(seconds).chain(judged));
        self.pending.clear();
        self.unconfirmed.clear();
        self.seconds.clear();
        self.judged.clear();
        self.unwanted.clear();
        let jobs = self.jobs.drain();
        jobs.map(|(_, job)| (job, Err(error.into()))).collect()
    }

    /// Why this master gives no more jobs, if that is so.
    pub fn stopped(&self) -> Option<&str> {
        self.stopped.as_deref()
    }

    /// Whether the job failed on this worker and another one has not tried it yet.
    /// The cause may be the machine, like a missing package.
    fn better_elsewhere(&self, job: &Job, kind: &Kind, who: &str, now: Instant) -> bool {
        let failed_on = |who: &str| job.failed_on.iter().any(|failed| failed == who);
        failed_on(who)
            && self.workers.iter().any(|(other, worker)| {
                !failed_on(tried_as(other, worker.guest.as_deref()))
                    && worker.at + WORKER_TIMEOUT > now
                    && kind.can_run_on(&worker.limits, worker.allow_install, &worker.engines)
                    && !self.refused(other, kind, now)
            })
    }

    /// Offers no jobs of the kind to the worker for a while.
    fn refuse(
        &mut self,
        session: String,
        kind: Kind,
        message: String,
        transient: bool,
        now: Instant,
    ) {
        let until = now + if transient { RETRY_TIME } else { REFUSAL_TIME };
        let refusal = Refusal { until, message };
        self.refusals.insert((session, kind), refusal);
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

        let pending = self.pending.iter();
        let pending = pending.map(|(kind, ids)| (self.sized(kind), ids));
        let stuck = pending.filter(|(kind, _)| {
            !self.workers.iter().any(|(session, worker)| {
                kind.can_run_on(&worker.limits, worker.allow_install, &worker.engines)
                    && !self.refused(session, kind, now)
            })
        });
        let waiting = |ids: &VecDeque<String>| {
            let jobs = ids.iter().filter_map(|id| self.jobs.get(id));
            jobs.filter(|job| job.queued && !job.sender.is_closed())
                .count()
        };
        let stuck: Vec<_> = stuck.map(|(kind, ids)| (kind, waiting(ids))).collect();
        let count: usize = stuck.iter().map(|(_, count)| count).sum();
        let Some((kind, _)) = stuck.iter().find(|(_, count)| *count > 0) else {
            return self.waiting_for_owner(now);
        };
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
        let refusal = self.refusals.iter().find(|((_, other), _)| other == kind);
        if let Some((_, refusal)) = refusal {
            text += &format!(". Refused by {}", refusal.message);
        }
        Some(text)
    }

    /// Says that jobs of guests wait for a machine of the owner that is not there.
    fn waiting_for_owner(&self, now: Instant) -> Option<String> {
        let mine = |kind: &Kind| {
            self.workers.iter().any(|(session, worker)| {
                worker.guest.is_none()
                    && kind.can_run_on(&worker.limits, worker.allow_install, &worker.engines)
                    && !self.refused(session, kind, now)
            })
        };
        let waits = |id: &&String| {
            let kind = (self.jobs.get(*id)).map(|job| self.sized(&Kind::of(&job.request)));
            self.needs_second(id) == Some(Check::Owner) && kind.is_some_and(|kind| !mine(&kind))
        };
        let count = self.unconfirmed.iter().filter(waits).count();
        let text = "jobs that guests ran wait for a machine of yours to run them as well, and \
                    none that is connected can. Start a worker, or connect with check_guests=0";
        (count > 0).then(|| format!("{count} {text}"))
    }

    /// Keeps the lease of a job that a worker is running. Returns whether the job
    /// is still wanted from that worker, or `None` if it belongs to another master.
    pub fn renew(&mut self, heartbeat: &Heartbeat, now: Instant) -> Option<bool> {
        if self.unwanted.contains_key(&heartbeat.job_id) {
            return Some(false);
        }
        if let Some(judged) = self.judged.get_mut(&heartbeat.job_id) {
            judged.deadline = now + judged.lease;
            return Some(true);
        }
        if let Some(second) = self.seconds.get_mut(&heartbeat.job_id) {
            let late = |job: &Job| second.guest.is_some() && job.overdue(Some(second.started), now);
            let wanted = |job: &Job| !job.sender.is_closed();
            let job = self.jobs.get(&second.job).filter(|job| wanted(job));
            // Its lease ends soon, like the one of a worker that went silent.
            if job.is_some_and(late) {
                return Some(false);
            }
            if job.is_some() {
                second.deadline = now + second.lease;
                return Some(true);
            }
            self.seconds.remove(&heartbeat.job_id);
            return Some(false);
        }
        let job = self.jobs.get_mut(&heartbeat.job_id)?;
        if job.sender.is_closed() {
            // Nobody is reading the batch anymore.
            self.jobs.remove(&heartbeat.job_id);
            return Some(false);
        }
        let late = job.guest.is_some() && job.overdue(job.started, now);
        let wanted = job.request.attempt == heartbeat.attempt && job.deadline.is_some() && !late;
        if wanted {
            job.deadline = Some(job.lease_end(now));
        }
        Some(wanted)
    }

    /// Whether the job, or the run, belongs to this master and is not forgotten.
    pub fn has(&self, job_id: &str) -> bool {
        self.jobs.contains_key(job_id)
            || self.seconds.contains_key(job_id)
            || self.judged.contains_key(job_id)
            || self.unwanted.contains_key(job_id)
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
        if self.unwanted.contains_key(&response.job_id) {
            return None;
        }
        if let Some(judged) = self.judged.get(&response.job_id) {
            // Nobody else can answer in its place.
            if guest == Some(judged.guest.as_str()) {
                self.judge(response);
            }
            return None;
        }
        let second = self.seconds.get(&response.job_id);
        let id = second
            .map_or(&response.job_id, |second| &second.job)
            .clone();
        let over = match second {
            Some(second) if second.guest.as_deref() != guest => return None,
            Some(_) => self.finish_second(response, now),
            None => self.finish_first(response, guest, now),
        };
        over.or_else(|| self.after(&id))
    }

    /// Compares what a guest answers with the output of a machine of the owner,
    /// which ended the job before. A run that fails proves nothing.
    fn judge(&mut self, response: JobResponse) {
        let Some(judged) = self.judged.remove(&response.job_id) else {
            return;
        };
        if let Outcome::Success {
            data: Some(text), ..
        } = response.outcome
        {
            let given = from_text(&text).ok().map(|output| hash(&output));
            if given.is_none() || given != judged.hash {
                self.caught.push(judged.guest);
            }
        }
    }

    /// What follows a change in the runs of a job. Returns the job if it is over.
    fn after(&mut self, id: &str) -> Option<Finished> {
        let left = |job: &Job| job.deadline.is_none() && !job.queued && job.answers.is_empty();
        let runs = self.seconds.values().any(|second| second.job == id);
        // The job failed where it ran first, and the other run gave no output either.
        if !runs && self.jobs.get(id).is_some_and(left) {
            return self.retry(id);
        }
        self.wait_for_second(id);
        self.settle(id)
    }

    fn finish_first(
        &mut self,
        response: JobResponse,
        guest: Option<&str>,
        now: Instant,
    ) -> Option<Finished> {
        // Unknown jobs are duplicates or belong to another master.
        let job = self.jobs.get_mut(&response.job_id)?;
        if guest.is_some() && job.guest.as_deref() != guest {
            return None;
        }
        match response.outcome {
            Outcome::Success { data: None, .. } if guest.is_some() => {
                let error = "a guest must send the output inside the message";
                self.fail(&response.job_id, error.into())
            }
            // Good from any attempt, even one that was considered lost.
            Outcome::Success {
                output,
                data,
                used_mb,
            } => {
                let current = job.request.attempt == response.attempt;
                let time = (job.started.filter(|_| current && job.deadline.is_some()))
                    .map(|started| now.saturating_duration_since(started));
                let used_mb = used_mb.filter(|_| guest.is_none());
                // The job is over for this worker, unless another one has it by now.
                if current || guest.is_some() {
                    job.deadline = None;
                }
                let guest = guest.map(str::to_string);
                job.answers
                    .push(Answer::new(guest, response.worker, output, data));
                self.ended(&response.job_id, time, used_mb);
                None
            }
            Outcome::Failed { reason, error } => {
                if job.request.attempt != response.attempt || job.deadline.is_none() {
                    return None;
                }
                // A browser does not say that the job stopped because it needed more RAM.
                if reason != FailReason::Timeout && job.request.declared_mb.is_some() {
                    self.outgrew(&response.job_id);
                    self.put_back(&response.job_id);
                    return None;
                }
                let error = format!("{reason:?}: {error}");
                // More memory than the job declared is too much on any node. A slow
                // node, however, may run out of time where a fast one would not. A
                // guest may lie, so another machine tries the job.
                if reason == FailReason::ResourceLimitExceeded && guest.is_none() {
                    let job = self.end(&response.job_id, None)?;
                    return Some((job, Err(format!("failed: {error}"))));
                }
                self.fail(&response.job_id, error)
            }
            Outcome::Rejected { error, transient } => {
                // The machine may still run such a job with less RAM.
                let kind = Kind::of(&job.request).with_ram(job.request.resources.ram_mb);
                let current = job.request.attempt == response.attempt && job.deadline.is_some();
                let message = format!("{}: {error}", response.worker);
                self.refuse(response.session, kind, message, transient, now);
                if current {
                    self.put_back(&response.job_id);
                }
                None
            }
        }
    }

    /// Records the response to a second run. Returns the job if it is over.
    fn finish_second(&mut self, response: JobResponse, now: Instant) -> Option<Finished> {
        let second = self.seconds.remove(&response.job_id)?;
        let job = self.jobs.get_mut(&second.job)?;
        let error = match response.outcome {
            Outcome::Success { data: None, .. } if second.guest.is_some() => {
                "a guest must send the output inside the message".into()
            }
            Outcome::Success {
                output,
                data,
                used_mb,
            } => {
                let used_mb = used_mb.filter(|_| second.guest.is_none());
                job.answers
                    .push(Answer::new(second.guest, response.worker, output, data));
                let time = now.saturating_duration_since(second.started);
                self.ended(&second.job, Some(time), used_mb);
                return None;
            }
            Outcome::Failed { reason, .. }
                if reason != FailReason::Timeout
                    && second.ram_mb < job.request.declared().ram_mb =>
            {
                self.outgrew(&second.job);
                return None;
            }
            Outcome::Failed { reason, error } => format!("{reason:?}: {error}"),
            Outcome::Rejected { error, transient } => {
                let kind = Kind::of(&job.request).with_ram(second.ram_mb);
                let message = format!("{}: {error}", response.worker);
                self.refuse(second.session, kind, message, transient, now);
                return None;
            }
        };
        let failed_on = tried_as(&second.session, second.guest.as_deref());
        job.failed_on.push(failed_on.into());
        // Nobody needed a copy, so the job loses no attempt with it.
        if second.copy {
            return None;
        }
        // Another worker gets the second run, a limited number of times.
        job.failures += 1;
        job.error = error;
        if job.failures < MAX_ATTEMPTS {
            return None;
        }
        self.give_up(&second.job)
    }

    /// Starts every lease again, for when no worker can reach this master.
    pub fn hold(&mut self, now: Instant) {
        for job in self.jobs.values_mut() {
            job.deadline = job.deadline.map(|_| job.lease_end(now));
        }
        for second in self.seconds.values_mut() {
            second.deadline = now + second.lease;
        }
        for judged in self.judged.values_mut() {
            judged.deadline = now + judged.lease;
        }
    }

    /// Takes jobs back from workers that went silent. Returns those that are over.
    pub fn expire(&mut self, now: Instant) -> Vec<Finished> {
        self.judged.retain(|_, judged| judged.deadline > now);
        self.unwanted.retain(|_, until| *until > now);
        let mut changed: Vec<String> = Vec::new();
        self.seconds.retain(|_, second| {
            let lost = second.deadline <= now;
            changed.extend(lost.then(|| second.job.clone()));
            !lost
        });
        let lost = |job: &&Job| job.deadline.is_some_and(|deadline| deadline <= now);
        let lost = self.jobs.values().filter(lost);
        let lost: Vec<String> = lost.map(|job| job.request.job_id.clone()).collect();
        let error = || "the worker stopped responding".into();
        let mut over: Vec<_> = (lost.iter())
            .filter_map(|id| self.fail(id, error()))
            .collect();
        changed.extend(lost);

        // A guest whose pair left is like a guest alone: one output is enough.
        for id in self.unconfirmed.clone() {
            let alone = |guest: &Option<String>| {
                (guest.as_deref()).is_none_or(|guest| !self.other_guest(&id, guest, now))
            };
            let waits = self.needs_second(&id) == Some(Check::Guest);
            let guests = self.jobs.get(&id).map(|job| {
                let answered = job.answers.iter().map(|answer| &answer.guest);
                answered.chain([&job.guest]).all(alone)
            });
            if let (true, Some(true), Some(job)) = (waits, guests, self.jobs.get_mut(&id)) {
                job.check = None;
                changed.push(id);
            }
        }
        for id in changed {
            over.extend(self.after(&id));
        }
        over
    }

    /// Counts a failure of the job where it ran first.
    fn fail(&mut self, id: &str, error: String) -> Option<Finished> {
        let is_mine = |second: &Second| second.job == id && second.guest.is_none();
        let runs = self.seconds.values().any(is_mine);
        let job = self.jobs.get_mut(id)?;
        job.failures += 1;
        let holder = job.holder.as_deref();
        let failed_on = holder.map(|session| tried_as(session, job.guest.as_deref()).into());
        job.failed_on.extend(failed_on);
        job.error = error;
        // A machine of the owner runs the job as well, and may still give the output.
        if runs {
            job.deadline = None;
            return None;
        }
        self.retry(id)
    }

    /// Puts the job back in line, or ends it after its last attempt.
    fn retry(&mut self, id: &str) -> Option<Finished> {
        if self.jobs.get(id)?.failures < MAX_ATTEMPTS {
            self.put_back(id);
            return None;
        }
        self.give_up(id)
    }

    fn give_up(&mut self, id: &str) -> Option<Finished> {
        let job = self.end(id, None)?;
        let error = format!("failed {MAX_ATTEMPTS} times, last error: {}", job.error);
        Some((job, Err(error)))
    }

    fn put_back(&mut self, id: &str) {
        if let Some(job) = self.jobs.get_mut(id) {
            job.deadline = None;
            job.queued = true;
            let kind = Kind::of(&job.request);
            self.pending_of(kind).push_front(id.into());
        }
    }
}

/// How a job remembers the worker that it failed on: by its session, or by its name if
/// it is a guest, which could say that it is another session.
fn tried_as<'a>(session: &'a str, guest: Option<&'a str>) -> &'a str {
    guest.unwrap_or(session)
}

/// Changes the RAM that the job gets. The request keeps what the job declared.
fn give_ram(request: &mut JobRequest, ram_mb: u64) {
    let declared = request.declared().ram_mb;
    request.declared_mb = (ram_mb < declared).then_some(declared);
    request.resources.ram_mb = ram_mb;
}

/// Adds a value to those of the kind, which goes to the end, and forgets the oldest.
fn record<T>(history: &mut Vec<(Kind, Vec<T>)>, kind: Kind, value: T) {
    let position = history.iter().position(|(other, _)| *other == kind);
    let (kind, mut values) = match position {
        Some(position) => history.remove(position),
        None => (kind, Vec::new()),
    };
    values.push(value);
    if values.len() > RUNS_KEPT {
        values.remove(0);
    }
    history.push((kind, values));
    if history.len() > KINDS_KEPT {
        history.remove(0);
    }
}

impl Answer {
    fn new(guest: Option<String>, worker: String, output: String, data: Option<String>) -> Self {
        let read = |text: &String| from_text(text).ok().map(|output| hash(&output));
        Self {
            guest,
            worker,
            hash: data.as_ref().and_then(read),
            stored: data.map_or(Stored::Object(output), Stored::Inline),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{EnvironmentRef, PROTOCOL, to_text, usual_priority};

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
            declared_mb: None,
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
            priority: usual_priority(),
        }
    }

    fn first_priority(session: &str, free: Resources) -> WorkRequest {
        WorkRequest {
            priority: FIRST_PRIORITY,
            ..worker(session, free)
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
            used_mb: None,
        }
    }

    fn failure() -> Outcome {
        Outcome::Failed {
            reason: FailReason::Exception,
            error: "boom".into(),
        }
    }

    fn response_of(session: &str, job_id: &str, attempt: u32, outcome: Outcome) -> JobResponse {
        JobResponse {
            job_id: job_id.into(),
            attempt,
            worker: session.into(),
            session: session.into(),
            outcome,
        }
    }

    fn beat(job_id: &str) -> Heartbeat {
        Heartbeat {
            job_id: job_id.into(),
            attempt: 1,
        }
    }

    /// Jobs "a", "b" and "c", which idle machines may run as well. The input of
    /// each one is its name.
    fn queue_with_copies(count: usize) -> (Queue, mpsc::UnboundedReceiver<Delivery>) {
        let (mut queue, receiver) = queue_with_job();
        let first = queue.jobs.remove("a").unwrap();
        queue.pending.clear();
        for (index, id) in ["a", "b", "c"].into_iter().take(count).enumerate() {
            let mut request = first.request.clone();
            request.job_id = id.into();
            request.inline_input = Some(id.into());
            let mut job = Job::new(request, index, first.sender.clone(), None);
            job.copies = true;
            queue.push(job);
        }
        (queue, receiver)
    }

    /// Asks for work, and says which job the worker got a copy of.
    fn copy_for(queue: &mut Queue, session: &str, now: Instant) -> Option<(String, String)> {
        let request = queue.take(&worker(session, NEEDED), None, now)?;
        assert!(!queue.jobs.contains_key(&request.job_id) && queue.has(&request.job_id));
        assert_eq!(request.attempt, 1);
        Some((request.job_id, request.inline_input.unwrap()))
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

    fn failed(reason: FailReason) -> Outcome {
        Outcome::Failed {
            reason,
            error: String::new(),
        }
    }

    #[test]
    fn exceeding_the_declared_memory_is_final() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        queue.take(&worker("first", NEEDED), None, now);
        let outcome = failed(FailReason::ResourceLimitExceeded);
        let (_, result) = queue.finish(response(1, outcome), None, now).unwrap();
        assert!(result.unwrap_err().contains("ResourceLimitExceeded"));
    }

    #[test]
    fn guest_that_says_a_job_fails_does_not_end_it() {
        let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
        let now = Instant::now();
        // A machine of the owner is there, but busy.
        let busy = WorkRequest {
            free: Resources::default(),
            engines: mine.engines.clone(),
            ..worker(&mine.session, NEEDED)
        };
        assert!(queue.hand_out(&busy, None, now, false).is_none());
        let job = queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        let outcome = failed(FailReason::ResourceLimitExceeded);
        let lie = response_of(&bob.session, &job.job_id, 1, outcome);
        assert!(queue.finish(lie, Some("bob"), now).is_none());

        // It does not get the job again by saying that it just started.
        let again = WorkRequest {
            session: "bob 2".into(),
            engines: bob.engines.clone(),
            ..worker("bob 2", NEEDED)
        };
        let other = queue.hand_out(&again, Some("bob"), now, false).unwrap();
        assert_ne!(other.job_id, job.job_id);
        let request = queue.hand_out(&mine, None, now, false).unwrap();
        assert_eq!(request.job_id, job.job_id);
    }

    #[test]
    fn guest_cannot_keep_a_job_for_longer_than_its_time_limit() {
        let (mut queue, [mine, bob, eve], _receiver) = queue_for_guests();
        let start = Instant::now();
        arrive(&mut queue, &eve, "eve", start);
        let first = queue.hand_out(&bob, Some("bob"), start, false).unwrap();
        let second = queue.hand_out(&eve, Some("eve"), start, false).unwrap();
        assert!(queue.seconds.contains_key(&second.job_id));
        let own = queue.hand_out(&mine, None, start, false).unwrap();
        let mut renew =
            |now| [&first, &second, &own].map(|job| queue.renew(&beat(&job.job_id), now).unwrap());
        // The jobs of this queue have no time, besides what a guest gets to start.
        assert_eq!(renew(start + GUEST_EXTRA_TIME), [true, true, true]);
        let late = start + GUEST_EXTRA_TIME + LEASE / 2;
        // A machine of the owner stops its jobs by itself.
        assert_eq!(renew(late), [false, false, true]);
        queue.expire(start + GUEST_EXTRA_TIME + LEASE);
        assert!(queue.jobs[&first.job_id].queued);
        assert!(queue.seconds.is_empty());
    }

    #[test]
    fn guest_that_fails_to_check_another_does_not_end_the_job() {
        let (mut queue, [_, bob, eve], _receiver) = queue_for_guests();
        let now = Instant::now();
        arrive(&mut queue, &eve, "eve", now);
        let job = queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        let second = queue.hand_out(&eve, Some("eve"), now, false).unwrap();
        assert!(queue.seconds.contains_key(&second.job_id));
        let lie = response_of(&eve.session, &second.job_id, 1, failure());
        assert!(queue.finish(lie, Some("eve"), now).is_none());
        let next = queue.hand_out(&eve, Some("eve"), now, false).unwrap();
        assert!(!queue.seconds.contains_key(&next.job_id));

        // Nobody is left to check the first guest, so its output is enough.
        assert!(
            queue
                .finish(answer(&job.job_id, b"x"), Some("bob"), now)
                .is_none()
        );
        let [(over, Ok(_))] = &queue.expire(now)[..] else {
            panic!("the job must be over");
        };
        assert!(!over.confirmed);
    }

    fn used(used_mb: u64) -> Outcome {
        Outcome::Success {
            output: String::new(),
            data: Some(String::new()),
            used_mb: Some(used_mb),
        }
    }

    /// Jobs that declared 100 MB: those that ended used `sizes`, and three wait.
    fn queue_after(
        sizes: &[u64],
        guest: Option<&str>,
    ) -> (Queue, mpsc::UnboundedReceiver<Delivery>) {
        let (mut queue, receiver) = queue_with_copies(1);
        let first = queue.jobs.remove("a").unwrap();
        for index in 0..sizes.len() + 3 {
            let mut request = first.request.clone();
            request.job_id = index.to_string();
            let mut job = Job::new(request, index, first.sender.clone(), None);
            job.copies = true;
            queue.push(job);
        }
        let now = Instant::now();
        for used_mb in sizes {
            let job = queue.hand_out(&worker("early", NEEDED), guest, now, false);
            let done = response_of("early", &job.unwrap().job_id, 1, used(*used_mb));
            assert!(queue.finish(done, guest, now).is_some());
        }
        (queue, receiver)
    }

    #[test]
    fn jobs_get_the_memory_that_others_of_their_kind_used() {
        let now = Instant::now();
        let take = |queue: &mut Queue, ram_mb| {
            let free = Resources { ram_mb, ..NEEDED };
            let job = queue.take(&worker("first", free), None, now)?;
            Some((job.resources.ram_mb, job.declared_mb))
        };
        // The most that one of them used, and a tenth more.
        let (mut queue, _receiver) = queue_after(&[50, 60, 50, 40, 50], None);
        assert_eq!(take(&mut queue, 65), None);
        assert_eq!(take(&mut queue, 66), Some((66, Some(100))));

        // Too few, too different, too close to what they declared, or from a guest.
        let sizes: [(&[u64], _); 4] = [
            (&[50; 4], None),
            (&[50, 61, 50, 40, 50], None),
            (&[95; 5], None),
            (&[50; 5], Some("bob")),
        ];
        for (sizes, guest) in sizes {
            let (mut queue, _receiver) = queue_after(sizes, guest);
            assert_eq!(take(&mut queue, 99), None);
            assert_eq!(take(&mut queue, 100), Some((100, None)));
        }
    }

    #[test]
    fn job_that_needs_more_than_the_others_used_gets_all_it_declared() {
        let (mut queue, _receiver) = queue_after(&[50; 5], None);
        let now = Instant::now();
        let first = worker("first", NEEDED);
        let answer =
            |job: &JobRequest, outcome| response_of("first", &job.job_id, job.attempt, outcome);
        let over = || failed(FailReason::ResourceLimitExceeded);
        let job = queue.take(&first, None, now).unwrap();
        assert_eq!(job.resources.ram_mb, 55);
        // A browser would not say why it stopped.
        let ended = queue.finish(answer(&job, failed(FailReason::Exception)), None, now);
        assert!(ended.is_none());
        assert_eq!(queue.jobs[&job.job_id].failures, 0);
        // The same machine may run it, and the jobs after it may be like it.
        let again = queue.take(&first, None, now).unwrap();
        assert_eq!((&again.job_id, again.attempt), (&job.job_id, 2));
        assert_eq!((again.resources, again.declared_mb), (NEEDED, None));
        let next = queue.take(&first, None, now).unwrap();
        assert_eq!(next.resources, NEEDED);
        // Now it is known how much it uses, and nothing helps one that needs even more.
        let ended = queue.finish(answer(&again, used(60)), None, now);
        assert!(ended.unwrap().1.is_ok());
        assert_eq!(queue.take(&first, None, now).unwrap().resources.ram_mb, 66);
        let ended = queue.finish(answer(&next, over()), None, now);
        assert!(ended.unwrap().1.is_err());
    }

    #[test]
    fn copy_that_needs_more_than_the_others_used_gets_all_it_declared() {
        let (mut queue, _receiver) = queue_after(&[50; 5], None);
        let now = Instant::now();
        while queue.jobs.values().any(|job| job.queued) {
            queue.take(&worker("slow", NEEDED), None, now).unwrap();
        }
        let fast = worker("fast", NEEDED);
        let copy = queue.take(&fast, None, now).unwrap();
        assert_eq!((copy.resources.ram_mb, copy.declared_mb), (55, Some(100)));
        let id = queue.seconds[&copy.job_id].job.clone();
        // Neither run has enough.
        for (session, run) in [("fast", &copy.job_id), ("slow", &id)] {
            let over = failed(FailReason::ResourceLimitExceeded);
            let ended = queue.finish(response_of(session, run, 1, over), None, now);
            assert!(ended.is_none());
        }
        assert!(queue.jobs.values().all(|job| job.failures == 0));
        let again = queue.take(&fast, None, now).unwrap();
        assert_eq!((&again.job_id, again.resources), (&id, NEEDED));
        let copy = queue.take(&fast, None, now).unwrap();
        assert_eq!(copy.resources, NEEDED);
        // Then it is known how much it uses.
        let done = response_of("fast", &id, again.attempt, used(60));
        assert!(queue.finish(done, None, now).unwrap().1.is_ok());
        assert_eq!(queue.sized(&Kind::of(&copy)).resources.ram_mb, 66);
    }

    #[test]
    fn worker_that_refused_a_job_gets_one_that_needs_less_memory() {
        let (mut queue, _receiver) = queue_after(&[50; 4], None);
        let now = Instant::now();
        let phone = worker("phone", NEEDED);
        let refuse = |queue: &mut Queue, ram_mb| {
            let job = queue.take(&phone, None, now).unwrap();
            assert_eq!(job.resources.ram_mb, ram_mb);
            let rejected = Outcome::Rejected {
                error: "no room".into(),
                transient: true,
            };
            let rejected = response_of("phone", &job.job_id, job.attempt, rejected);
            assert!(queue.finish(rejected, None, now).is_none());
            assert!(queue.take(&phone, None, now).is_none());
        };
        refuse(&mut queue, 100);
        let job = queue.take(&worker("first", NEEDED), None, now).unwrap();
        let done = response_of("first", &job.job_id, job.attempt, used(50));
        assert!(queue.finish(done, None, now).is_some());
        refuse(&mut queue, 55);
    }

    #[test]
    fn job_that_runs_out_of_time_goes_to_a_machine_that_has_not_tried_it() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        let (first, second) = (worker("first", NEEDED), worker("second", NEEDED));
        // The second worker is busy, but it is there.
        let mut busy = worker("second", NEEDED);
        busy.free = Resources::default();
        queue.take(&busy, None, now);

        queue.take(&first, None, now);
        let timeout = || failed(FailReason::Timeout);
        assert!(queue.finish(response(1, timeout()), None, now).is_none());
        assert!(queue.take(&first, None, now).is_none());
        assert_eq!(queue.take(&second, None, now).unwrap().attempt, 2);

        // A job that is too long for every machine gives up like any other.
        let from_second = response_of("second", "a", 2, timeout());
        assert!(queue.finish(from_second, None, now).is_none());
        assert_eq!(queue.take(&first, None, now).unwrap().attempt, 3);
        let (_, result) = queue.finish(response(3, timeout()), None, now).unwrap();
        let error = result.unwrap_err();
        assert!(error.contains("failed 3 times") && error.contains("Timeout"));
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
    fn leases_do_not_end_while_the_server_is_away() {
        let (mut queue, _receiver) = queue_with_copies(1);
        let start = Instant::now();
        queue.take(&worker("first", NEEDED), None, start);
        queue.take(&worker("second", NEEDED), None, start);
        queue.hold(start + LEASE * 2);
        let back = start + LEASE * 3 - Duration::from_secs(1);
        assert!(queue.expire(back).is_empty());
        assert_eq!(queue.renew(&beat("a"), back), Some(true));
        assert_eq!(queue.seconds.len(), 1);
        queue.expire(start + LEASE * 3);
        assert!(queue.seconds.is_empty());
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

    /// Two jobs, a machine of the owner and two guests, which can all run them.
    fn queue_for_guests() -> (Queue, [WorkRequest; 3], mpsc::UnboundedReceiver<Delivery>) {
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
                declared_mb: None,
                timeout_ms: 0,
                lease_ms: LEASE.as_millis() as u64,
            };
            queue.push(Job::new(request, 0, sender.clone(), None));
        }
        let wasm = |session| WorkRequest {
            engines: vec![Engine::Wasm],
            ..worker(session, NEEDED)
        };
        (
            queue,
            [wasm("mine"), wasm("bob 1"), wasm("eve 1")],
            receiver,
        )
    }

    fn answer(job_id: &str, output: &[u8]) -> JobResponse {
        let outcome = Outcome::Success {
            output: String::new(),
            data: Some(to_text(output)),
            used_mb: None,
        };
        JobResponse {
            job_id: job_id.into(),
            ..response(1, outcome)
        }
    }

    fn output(finished: Option<Finished>) -> (Job, Vec<u8>) {
        let (job, Ok(Stored::Inline(text))) = finished.unwrap() else {
            panic!("the job has no output inside the message");
        };
        (job, from_text(&text).unwrap())
    }

    /// The guest shows up, with no room for a job.
    fn arrive(queue: &mut Queue, guest: &WorkRequest, name: &str, now: Instant) {
        let busy = WorkRequest {
            free: Resources::default(),
            engines: guest.engines.clone(),
            ..worker(&guest.session, NEEDED)
        };
        assert!(queue.hand_out(&busy, Some(name), now, false).is_none());
    }

    #[test]
    fn guest_alone_runs_most_jobs_alone() {
        let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
        let now = Instant::now();
        let job = queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        assert_eq!((job.job_id.as_str(), job.attempt), ("a", 1));
        // Nobody runs it as well, so the others get the next job.
        let next = queue.hand_out(&mine, None, now, false).unwrap();
        assert_eq!(next.job_id, "b");

        let (job, output) = output(queue.finish(answer("a", b"any"), Some("bob"), now));
        assert_eq!(output, b"any");
        assert!(!job.confirmed && queue.caught().is_empty());
        let (job, _) = output_of_mine(&mut queue, "b", now);
        assert!(job.confirmed);
    }

    fn output_of_mine(queue: &mut Queue, job_id: &str, now: Instant) -> (Job, Vec<u8>) {
        output(queue.finish(answer(job_id, b"right"), None, now))
    }

    #[test]
    fn machine_of_the_owner_runs_a_share_of_the_jobs_of_a_guest() {
        let (mut queue, [mine, bob, eve], _receiver) = queue_for_guests();
        let now = Instant::now();
        queue.hand_out(&bob, Some("bob"), now, true).unwrap();
        assert!(queue.stuck(now).unwrap().contains("machine of yours"));
        // The second run is not for guests. To the worker, it is a job like any other.
        let other = queue.hand_out(&eve, Some("eve"), now, false).unwrap();
        assert_eq!(other.job_id, "b");
        let second = queue.hand_out(&mine, None, now, false).unwrap();
        assert!(second.job_id != "a" && second.job_id != "b" && queue.has(&second.job_id));
        assert_eq!(second.inline_input.as_deref(), Some("input of a"));
        assert_eq!((second.attempt, second.module.as_str()), (1, "module"));
        let heartbeat = Heartbeat {
            job_id: second.job_id.clone(),
            attempt: 1,
        };
        assert_eq!(queue.renew(&heartbeat, now), Some(true));

        // The output of the guest waits for the other one, which is the one that counts.
        assert!(
            queue
                .finish(answer("a", b"right"), Some("bob"), now)
                .is_none()
        );
        assert!(queue.has("a"));
        let (job, output) = output_of_mine(&mut queue, &second.job_id, now);
        assert_eq!(output, b"right");
        assert!(job.confirmed && queue.caught().is_empty() && !queue.has(&second.job_id));
    }

    #[test]
    fn wrong_output_of_a_guest_is_caught_whoever_answers_first() {
        for guest_first in [true, false] {
            let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
            let now = Instant::now();
            queue.hand_out(&bob, Some("bob"), now, true).unwrap();
            let second = queue.hand_out(&mine, None, now, false).unwrap();
            let wrong = answer("a", b"wrong");
            let right = answer(&second.job_id, b"right");
            let finished = if guest_first {
                assert!(queue.finish(wrong, Some("bob"), now).is_none());
                queue.finish(right, None, now)
            } else {
                // The output of the owner does not wait for the guest, which goes on.
                let finished = queue.finish(right, None, now);
                assert!(queue.caught().is_empty() && queue.has("a"));
                assert_eq!(queue.renew(&beat("a"), now), Some(true));
                // Nobody else can answer in its place.
                assert!(queue.finish(answer("a", b"x"), Some("eve"), now).is_none());
                assert!(queue.caught().is_empty());
                assert!(queue.finish(wrong, Some("bob"), now).is_none());
                finished
            };
            let (job, output) = output(finished);
            assert_eq!(output, b"right");
            assert!(job.confirmed && !queue.has("a"));
            assert_eq!(queue.caught(), ["bob"]);
            assert!(queue.caught().is_empty());

            // After that, the master ends its jobs and gives no more.
            let stopped = queue.stop("stopped");
            assert_eq!(stopped.len(), 1);
            assert!(stopped[0].1.as_ref().is_err_and(|error| error == "stopped"));
            assert_eq!(queue.stopped(), Some("stopped"));
            assert!(queue.take(&mine, None, now).is_none());
        }
    }

    #[test]
    fn guest_that_is_right_or_silent_after_the_owner_is_not_caught() {
        let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
        let now = Instant::now();
        for job_id in ["a", "b"] {
            queue.hand_out(&bob, Some("bob"), now, true).unwrap();
            let second = queue.hand_out(&mine, None, now, false).unwrap();
            output_of_mine(&mut queue, &second.job_id, now);
            assert!(queue.has(job_id));
        }
        assert!(
            queue
                .finish(answer("a", b"right"), Some("bob"), now)
                .is_none()
        );
        // The guest never answers for the other job, which is then forgotten.
        assert!(queue.expire(now + LEASE).is_empty());
        assert!(!queue.has("a") && !queue.has("b") && queue.caught().is_empty());
    }

    #[test]
    fn two_guests_run_the_jobs_of_each_other() {
        let (mut queue, [mine, bob, eve], _receiver) = queue_for_guests();
        let now = Instant::now();
        arrive(&mut queue, &eve, "eve", now);
        let first = queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        // Its own job would prove nothing, and the machines of the owner have more to do.
        let next = queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        assert_eq!((first.job_id.as_str(), next.job_id.as_str()), ("a", "b"));
        assert!(queue.hand_out(&mine, None, now, false).is_none());
        let second = queue.hand_out(&eve, Some("eve"), now, false).unwrap();
        assert_eq!(second.inline_input.as_deref(), Some("input of a"));
        assert!(queue.guest_reads("eve", "module") && second.job_id != "a");

        // Two guests that agree are right.
        assert!(
            queue
                .finish(answer("a", b"right"), Some("bob"), now)
                .is_none()
        );
        let from_eve = answer(&second.job_id, b"right");
        let (job, _) = output(queue.finish(from_eve, Some("eve"), now));
        assert!(job.confirmed && queue.caught().is_empty());

        // When they disagree, a machine of the owner says who is right.
        let second = queue.hand_out(&eve, Some("eve"), now, false).unwrap();
        assert_eq!(second.inline_input.as_deref(), Some("input of b"));
        assert!(
            queue
                .finish(answer("b", b"right"), Some("bob"), now)
                .is_none()
        );
        let from_eve = answer(&second.job_id, b"wrong");
        assert!(queue.finish(from_eve, Some("eve"), now).is_none());
        assert!(queue.hand_out(&eve, Some("eve"), now, false).is_none());
        let third = queue.hand_out(&mine, None, now, false).unwrap();
        let (job, output) = output_of_mine(&mut queue, &third.job_id, now);
        assert_eq!(output, b"right");
        assert!(job.confirmed);
        assert_eq!(queue.caught(), ["eve"]);
    }

    #[test]
    fn guest_whose_pair_left_is_like_a_guest_alone() {
        let (mut queue, [_, bob, eve], _receiver) = queue_for_guests();
        let now = Instant::now();
        arrive(&mut queue, &eve, "eve", now);
        queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        assert!(
            queue
                .finish(answer("a", b"any"), Some("bob"), now)
                .is_none()
        );
        assert!(queue.expire(now).is_empty());
        let over = queue.expire(now + WORKER_TIMEOUT);
        assert_eq!(over.len(), 1);
        assert!(!over[0].0.confirmed);
    }

    #[test]
    fn lost_second_run_goes_to_another_worker() {
        let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
        let now = Instant::now();
        queue.hand_out(&bob, Some("bob"), now, true).unwrap();
        let second = queue.hand_out(&mine, None, now, false).unwrap();
        let failed = JobResponse {
            job_id: second.job_id.clone(),
            ..response(1, failure())
        };
        assert!(queue.finish(failed, None, now).is_none());
        let again = queue.hand_out(&mine, None, now, false).unwrap();
        assert_eq!(again.inline_input.as_deref(), Some("input of a"));
        assert!(queue.expire(now + LEASE).is_empty());
        let third = queue.hand_out(&mine, None, now + LEASE, false).unwrap();
        assert_eq!(third.inline_input.as_deref(), Some("input of a"));
        assert!(!queue.has(&again.job_id));
    }

    #[test]
    fn guest_answers_only_for_its_jobs_and_inside_the_message() {
        let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
        let now = Instant::now();
        let job = queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        assert!(queue.guest_reads("bob", "module") && !queue.guest_reads("eve", "module"));

        let from_eve = queue.finish(answer("a", b"forged"), Some("eve"), now);
        assert!(from_eve.is_none() && queue.has("a"));
        // Only the machines of the owner may put outputs in the store.
        let in_store = response(job.attempt, success());
        assert!(queue.finish(in_store, Some("bob"), now).is_none());
        let again = queue.hand_out(&mine, None, now, false).unwrap();
        assert_eq!((again.job_id.as_str(), again.attempt), ("a", 2));
        // The job went to another machine, so the guest no longer answers for it.
        assert!(
            queue
                .finish(answer("a", b"late"), Some("bob"), now)
                .is_none()
        );
        let (job, _) = output_of_mine(&mut queue, "a", now);
        assert_eq!(job.worker.as_deref(), Some("first"));
    }

    #[test]
    fn idle_machine_runs_the_jobs_that_others_have_the_oldest_first() {
        let (mut queue, _receiver) = queue_with_copies(3);
        let now = Instant::now();
        let second = Duration::from_secs(1);
        let slow = worker("slow", NEEDED);
        assert_eq!(queue.take(&slow, None, now + second).unwrap().job_id, "a");
        assert_eq!(queue.take(&slow, None, now).unwrap().job_id, "b");
        // A job that nobody has comes before a copy.
        let fast = worker("fast", NEEDED);
        assert_eq!(queue.take(&fast, None, now).unwrap().job_id, "c");

        // To the worker, a copy is a job like any other, with an id of its own.
        let (_, first) = copy_for(&mut queue, "fast", now + second).unwrap();
        let (_, next) = copy_for(&mut queue, "fast", now + second).unwrap();
        assert_eq!((first.as_str(), next.as_str()), ("b", "a"));
        // Each job has one copy, and never on the machine that has the job.
        assert!(copy_for(&mut queue, "fast", now + second).is_none());
        assert!(copy_for(&mut queue, "other", now + second).unwrap().1 == "c");
        assert!(copy_for(&mut queue, "other", now + second).is_none());
        assert!(queue.take(&slow, None, now + second).is_none());
    }

    #[test]
    fn copies_are_only_for_machines_of_the_owner_and_batches_that_want_them() {
        let (mut queue, _receiver) = queue_with_copies(1);
        let now = Instant::now();
        queue.take(&worker("first", NEEDED), None, now);
        // What a guest gives alone may be wrong.
        let guest = worker("bob 1", NEEDED);
        assert!(queue.hand_out(&guest, Some("bob"), now, false).is_none());
        // The master keeps listening to workers while a job can be copied.
        assert!(queue.has_pending());
        assert!(copy_for(&mut queue, "second", now).is_some());

        let (mut queue, _receiver) = queue_with_job();
        queue.take(&worker("first", NEEDED), None, now);
        assert!(!queue.has_pending());
        assert!(queue.take(&worker("second", NEEDED), None, now).is_none());
    }

    #[test]
    fn first_output_counts_and_the_other_worker_is_told_to_stop() {
        for copy_first in [true, false] {
            let (mut queue, _receiver) = queue_with_copies(1);
            let now = Instant::now();
            queue.take(&worker("slow", NEEDED), None, now);
            let (copy, _) = copy_for(&mut queue, "fast", now).unwrap();
            assert_eq!(queue.renew(&beat(&copy), now), Some(true));
            let (winner, loser) = match copy_first {
                true => (("fast", copy.as_str()), ("slow", "a")),
                false => (("slow", "a"), ("fast", copy.as_str())),
            };
            let won = response_of(winner.0, winner.1, 1, success());
            let (job, _) = queue.finish(won, None, now).unwrap();
            assert_eq!(job.worker.as_deref(), Some(winner.0));
            assert!(job.confirmed);
            assert_eq!(queue.stops(), [stop_subject(None, loser.1)]);
            assert!(queue.stops().is_empty());

            // If it misses that, it hears it at its next heartbeat. Its output is not used.
            assert_eq!(queue.renew(&beat(loser.1), now), Some(false));
            let late = response_of(loser.0, loser.1, 1, success());
            assert!(queue.has(loser.1) && queue.finish(late, None, now).is_none());
            // Later, the run is forgotten, like the job of another master.
            assert!(queue.expire(now + LEASE).is_empty());
            assert_eq!(queue.renew(&beat(loser.1), now + LEASE), None);
        }
    }

    #[test]
    fn master_that_stops_tells_everyone_who_has_a_job() {
        let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
        let now = Instant::now();
        queue.jobs.get_mut("a").unwrap().copies = true;
        queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        queue.hand_out(&mine, None, now, false).unwrap();
        let copy = queue.hand_out(&mine, None, now, false).unwrap().job_id;
        // The guest goes on after this, to be compared.
        output_of_mine(&mut queue, &copy, now);
        assert!(queue.stops().is_empty());

        queue.stop("the script ended");
        let mut stops = queue.stops();
        stops.sort();
        assert_eq!(stops, ["_INBOX.stop.b", "_INBOX_bob.stop.a"]);
        assert!(queue.hand_out(&mine, None, now, false).is_none());
    }

    #[test]
    fn failed_copy_costs_no_attempt_and_does_not_return_to_that_machine() {
        let (mut queue, _receiver) = queue_with_copies(1);
        let now = Instant::now();
        queue.take(&worker("slow", NEEDED), None, now);
        let (copy, _) = copy_for(&mut queue, "fast", now).unwrap();
        let broken = response_of("fast", &copy, 1, failure());
        assert!(queue.finish(broken, None, now).is_none());
        assert_eq!(queue.jobs["a"].failures, 0);
        assert!(copy_for(&mut queue, "fast", now).is_none());

        // A copy whose worker went silent goes to another machine as well.
        let (lost, _) = copy_for(&mut queue, "other", now).unwrap();
        assert_eq!(queue.renew(&beat("a"), now + LEASE / 2), Some(true));
        assert!(queue.expire(now + LEASE).is_empty());
        assert!(!queue.has(&lost) && queue.jobs["a"].failures == 0);
        assert!(copy_for(&mut queue, "third", now + LEASE).is_some());
    }

    #[test]
    fn machine_that_refuses_a_copy_gets_it_again_after_a_while() {
        for (transient, pause) in [(true, RETRY_TIME), (false, REFUSAL_TIME)] {
            let (mut queue, _receiver) = queue_with_copies(1);
            let now = Instant::now();
            queue.take(&worker("first", NEEDED), None, now);
            let second = worker("second", NEEDED);
            let copy = queue.take(&second, None, now).unwrap();
            let error = "no room".into();
            let refusal = Outcome::Rejected { error, transient };
            let refusal = response_of("second", &copy.job_id, 1, refusal);
            assert!(queue.finish(refusal, None, now).is_none());
            let soon = now + pause - Duration::from_secs(1);
            assert!(queue.take(&second, None, soon).is_none());
            assert!(queue.take(&second, None, now + pause).is_some());
        }
    }

    #[test]
    fn copy_waits_until_the_job_takes_one_and_a_half_times_as_long_as_most_of_its_kind() {
        let (mut queue, _receiver) = queue_with_copies(2);
        let now = Instant::now();
        let seconds = Duration::from_secs;
        queue.take(&worker("fast", NEEDED), None, now);
        queue.take(&worker("slow", NEEDED), None, now + seconds(8));
        // Until a job of the kind ends, nobody knows how long they take.
        let done = response_of("fast", "a", 1, success());
        assert!(queue.finish(done, None, now + seconds(10)).is_some());

        assert!(copy_for(&mut queue, "fast", now + seconds(10)).is_none());
        assert!(copy_for(&mut queue, "fast", now + seconds(22)).is_none());
        let (_, copied) = copy_for(&mut queue, "fast", now + seconds(23)).unwrap();
        assert_eq!(copied, "b");
    }

    #[test]
    fn first_priority_copies_the_jobs_of_the_others_at_once_the_newest_first() {
        let (mut queue, _receiver) = queue_with_copies(3);
        let now = Instant::now();
        let seconds = Duration::from_secs;
        let mac = first_priority("mac", NEEDED);
        queue.take(&worker("phone", NEEDED), None, now);
        queue.take(&worker("phone", NEEDED), None, now + seconds(1));
        queue.take(&mac, None, now);
        let done = response_of("mac", "c", 1, success());
        assert!(queue.finish(done, None, now + seconds(10)).is_some());

        // The jobs are not late, so other machines wait.
        let later = now + seconds(11);
        assert!(copy_for(&mut queue, "laptop", later).is_none());
        let first = queue.take(&mac, None, later).unwrap();
        assert_eq!(first.inline_input.as_deref(), Some("b"));
        let next = queue.take(&mac, None, later).unwrap();
        assert_eq!(next.inline_input.as_deref(), Some("a"));
        // One machine of the first priority is enough for each job.
        assert!(queue.take(&mac, None, later).is_none());
        let other = first_priority("other mac", NEEDED);
        assert!(queue.take(&other, None, later).is_none());

        // The phone goes on, and counts if it ends first.
        assert_eq!(queue.renew(&beat("b"), later), Some(true));
        let done = response_of("phone", "b", 1, success());
        let (job, _) = queue.finish(done, None, later).unwrap();
        assert_eq!(job.worker.as_deref(), Some("phone"));
        assert_eq!(queue.renew(&beat(&first.job_id), later), Some(false));
    }

    #[test]
    fn first_priority_runs_a_job_that_two_other_machines_have() {
        let (mut queue, _receiver) = queue_with_copies(1);
        let now = Instant::now();
        queue.take(&worker("phone", NEEDED), None, now);
        let (copy, _) = copy_for(&mut queue, "laptop", now).unwrap();
        assert!(copy_for(&mut queue, "other", now).is_none());
        let mac = first_priority("mac", NEEDED);
        let fast = queue.take(&mac, None, now).unwrap().job_id;

        let done = response_of("mac", &fast, 1, success());
        let (job, _) = queue.finish(done, None, now).unwrap();
        assert_eq!(job.worker.as_deref(), Some("mac"));
        // Both of the others stop.
        assert_eq!(queue.renew(&beat("a"), now), Some(false));
        assert_eq!(queue.renew(&beat(&copy), now), Some(false));
    }

    #[test]
    fn first_priority_leaves_room_for_a_job_in_line() {
        let (mut queue, _receiver) = queue_with_copies(3);
        let now = Instant::now();
        let mut mac = first_priority("mac", NEEDED);
        queue.take(&mac, None, now);
        queue.take(&worker("phone", NEEDED), None, now);
        let done = response_of("mac", "a", 1, success());
        assert!(queue.finish(done, None, now).is_some());
        let kind = Kind::of(&queue.jobs["b"].request);
        record(&mut queue.durations, kind.clone(), LEASE);
        record(&mut queue.durations, kind, LEASE);

        // The last job needs both threads, and one is busy.
        let mut big = queue.jobs.remove("c").unwrap();
        big.request.resources.threads = 2;
        queue.pending.clear();
        queue.push(big);
        mac.limits.threads = 2;
        assert!(queue.take(&mac, None, now).is_none());
        mac.free.threads = 2;
        assert_eq!(queue.take(&mac, None, now).unwrap().job_id, "c");
        assert!(queue.take(&mac, None, now).is_some());
    }

    #[test]
    fn guest_does_not_count_as_first_priority() {
        let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
        let now = Instant::now();
        let first = |work| WorkRequest {
            priority: FIRST_PRIORITY,
            ..work
        };
        let (mine, bob) = (first(mine), first(bob));
        queue.jobs.get_mut("a").unwrap().copies = true;
        queue.hand_out(&bob, Some("bob"), now, false).unwrap();
        let kind = Kind::of(&queue.jobs["a"].request);
        record(&mut queue.durations, kind, LEASE);
        assert_eq!(queue.hand_out(&mine, None, now, false).unwrap().job_id, "b");
        assert!(queue.hand_out(&bob, Some("bob"), now, false).is_none());
        let copy = queue.hand_out(&mine, None, now, false).unwrap();
        assert_eq!(copy.inline_input.as_deref(), Some("input of a"));
    }

    #[test]
    fn job_that_fails_where_it_ran_first_waits_for_its_copy() {
        let (mut queue, _receiver) = queue_with_copies(1);
        let now = Instant::now();
        queue.take(&worker("slow", NEEDED), None, now);
        let (copy, _) = copy_for(&mut queue, "fast", now).unwrap();
        let timeout = response_of("slow", "a", 1, failed(FailReason::Timeout));
        assert!(queue.finish(timeout, None, now).is_none());
        // The slow machine stops, and nobody else gets the job meanwhile.
        assert_eq!(queue.renew(&beat("a"), now), Some(false));
        assert!(queue.take(&worker("other", NEEDED), None, now).is_none());
        let done = response_of("fast", &copy, 1, success());
        let (job, _) = queue.finish(done, None, now).unwrap();
        assert_eq!(job.worker.as_deref(), Some("fast"));
    }

    #[test]
    fn job_goes_back_in_line_when_its_copy_gives_no_output_either() {
        for last_attempt in [false, true] {
            let (mut queue, _receiver) = queue_with_copies(1);
            let now = Instant::now();
            queue.take(&worker("slow", NEEDED), None, now);
            let (copy, _) = copy_for(&mut queue, "fast", now).unwrap();
            if last_attempt {
                queue.jobs.get_mut("a").unwrap().failures = MAX_ATTEMPTS - 1;
            }
            let timeout = response_of("slow", "a", 1, failed(FailReason::Timeout));
            assert!(queue.finish(timeout, None, now).is_none());
            let broken = response_of("fast", &copy, 1, failure());
            let over = queue.finish(broken, None, now);
            if last_attempt {
                let error = over.unwrap().1.unwrap_err();
                assert!(error.contains("failed 3 times") && error.contains("Timeout"));
            } else {
                assert!(over.is_none());
                let again = queue.take(&worker("other", NEEDED), None, now).unwrap();
                assert_eq!((again.job_id.as_str(), again.attempt), ("a", 2));
            }
        }
    }

    #[test]
    fn copy_of_the_job_of_a_guest_checks_the_guest_if_it_ends_first() {
        for copy_first in [true, false] {
            let (mut queue, [mine, bob, _], _receiver) = queue_for_guests();
            let now = Instant::now();
            queue.jobs.get_mut("a").unwrap().copies = true;
            // Nobody has to run this job as well.
            queue.hand_out(&bob, Some("bob"), now, false).unwrap();
            assert_eq!(queue.hand_out(&mine, None, now, false).unwrap().job_id, "b");
            let copy = queue.hand_out(&mine, None, now, false).unwrap();
            assert_eq!(copy.inline_input.as_deref(), Some("input of a"));
            let from_guest = answer("a", b"wrong");
            if copy_first {
                let (job, output) = output_of_mine(&mut queue, &copy.job_id, now);
                assert!(job.confirmed && output == b"right");
                assert_eq!(queue.renew(&beat("a"), now), Some(true));
                assert!(queue.finish(from_guest, Some("bob"), now).is_none());
                assert_eq!(queue.caught(), ["bob"]);
            } else {
                // A copy never makes a job take longer: the guest was first.
                let (job, output) = output(queue.finish(from_guest, Some("bob"), now));
                assert!(!job.confirmed && output == b"wrong");
                assert_eq!(queue.renew(&beat(&copy.job_id), now), Some(false));
                assert!(queue.caught().is_empty());
            }
        }
    }
}
