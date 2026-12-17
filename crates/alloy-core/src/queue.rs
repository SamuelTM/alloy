//! Job bookkeeping of the master, free of network code.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use crate::protocol::{Heartbeat, JobRequest, JobResponse, Outcome};

/// How many times a job may fail or lose its worker before giving up.
const MAX_ATTEMPTS: u32 = 3;

#[derive(Clone, Debug)]
pub struct JobOptions {
    pub timeout: Duration,
    pub lease: Duration,
}

pub type Output = anyhow::Result<Vec<u8>>;

pub struct Job {
    pub request: JobRequest,
    pub index: usize,
    pub sender: mpsc::UnboundedSender<(usize, Output)>,
    failures: u32,
    /// When the current worker is considered lost. `None` while pending.
    deadline: Option<Instant>,
}

impl Job {
    pub fn new(
        request: JobRequest,
        index: usize,
        sender: mpsc::UnboundedSender<(usize, Output)>,
    ) -> Self {
        Self {
            request,
            index,
            sender,
            failures: 0,
            deadline: None,
        }
    }

    fn lease_end(&self, now: Instant) -> Instant {
        now + Duration::from_millis(self.request.lease_ms)
    }
}

/// A job that left the queue, with its output object or its error.
pub type Finished = (Job, Result<String, String>);

#[derive(Default)]
pub struct Queue {
    jobs: HashMap<String, Job>,
    /// May still list finished jobs. `take` skips them.
    pending: VecDeque<String>,
}

impl Queue {
    pub fn push(&mut self, job: Job) {
        self.pending.push_back(job.request.job_id.clone());
        self.jobs.insert(job.request.job_id.clone(), job);
    }

    /// Picks the next job and starts its lease.
    pub fn take(&mut self, now: Instant) -> Option<JobRequest> {
        while let Some(id) = self.pending.pop_front() {
            let Some(job) = self.jobs.get_mut(&id) else {
                continue;
            };
            // Nobody is reading this batch anymore.
            if job.sender.is_closed() {
                self.jobs.remove(&id);
                continue;
            }
            job.request.attempt += 1;
            job.deadline = Some(job.lease_end(now));
            return Some(job.request.clone());
        }
        None
    }

    pub fn renew(&mut self, heartbeat: &Heartbeat, now: Instant) {
        if let Some(job) = self.jobs.get_mut(&heartbeat.job_id)
            && job.request.attempt == heartbeat.attempt
            && job.deadline.is_some()
        {
            job.deadline = Some(job.lease_end(now));
        }
    }

    /// Records a response. Returns the job if it is over.
    pub fn finish(&mut self, response: JobResponse) -> Option<Finished> {
        // Unknown jobs are duplicates or belong to another master.
        let job = self.jobs.get(&response.job_id)?;
        match response.outcome {
            // Good from any attempt, even one that was considered lost.
            Outcome::Success { output } => {
                let job = self.jobs.remove(&response.job_id)?;
                Some((job, Ok(output)))
            }
            Outcome::Failed { reason, error } => {
                if job.request.attempt != response.attempt || job.deadline.is_none() {
                    return None;
                }
                self.fail(&response.job_id, format!("{reason:?}: {error}"))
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
        job.deadline = None;
        if job.failures < MAX_ATTEMPTS {
            self.pending.push_front(id.into());
            return None;
        }
        let job = self.jobs.remove(id)?;
        let error = format!("failed {MAX_ATTEMPTS} times, last error: {error}");
        Some((job, Err(error)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::FailReason;

    const LEASE: Duration = Duration::from_secs(30);

    fn queue_with_job() -> (Queue, mpsc::UnboundedReceiver<(usize, Output)>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let request = JobRequest {
            job_id: "a".into(),
            attempt: 0,
            module: String::new(),
            inputs: vec![],
            timeout_ms: 0,
            lease_ms: LEASE.as_millis() as u64,
        };
        let mut queue = Queue::default();
        queue.push(Job::new(request, 0, sender));
        (queue, receiver)
    }

    fn response(attempt: u32, outcome: Outcome) -> JobResponse {
        JobResponse {
            job_id: "a".into(),
            attempt,
            outcome,
        }
    }

    fn success() -> Outcome {
        Outcome::Success { output: "x".into() }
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
        assert_eq!(queue.take(start).unwrap().attempt, 1);
        assert!(queue.take(start).is_none());

        assert!(queue.expire(start + LEASE).is_empty());
        assert_eq!(queue.take(start + LEASE).unwrap().attempt, 2);

        // The first worker was only slow. Its result counts, the second does not.
        assert!(queue.finish(response(1, success())).is_some());
        assert!(queue.finish(response(2, success())).is_none());
    }

    #[test]
    fn heartbeat_keeps_the_job() {
        let (mut queue, _receiver) = queue_with_job();
        let start = Instant::now();
        queue.take(start);
        let heartbeat = Heartbeat {
            job_id: "a".into(),
            attempt: 1,
        };
        queue.renew(&heartbeat, start + LEASE / 2);
        queue.expire(start + LEASE);
        assert!(queue.take(start + LEASE).is_none());
    }

    #[test]
    fn gives_up_after_the_last_attempt() {
        let (mut queue, _receiver) = queue_with_job();
        let now = Instant::now();
        for attempt in 1..MAX_ATTEMPTS {
            queue.take(now);
            assert!(queue.finish(response(attempt, failure())).is_none());
        }
        queue.take(now);
        // A late failure of an old attempt does not count.
        assert!(queue.finish(response(1, failure())).is_none());
        let (_, result) = queue.finish(response(MAX_ATTEMPTS, failure())).unwrap();
        assert!(result.unwrap_err().contains("boom"));
    }
}
