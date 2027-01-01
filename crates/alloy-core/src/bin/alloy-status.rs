//! Serves a page that shows the workers and the jobs of the cluster.
//!
//! It only reads what workers and masters say to each other, so it knows nothing
//! about the jobs that wait inside a master, and nothing from before it started.
//! Anyone in the network can open the page, so it shows no keys, inputs or outputs,
//! and has nothing that changes the cluster.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use alloy_core::access::{connect_with, is_connected};
use alloy_core::https::serve;
use alloy_core::log::log;
use alloy_core::protocol::{
    Engine, HEARTBEAT_SUBJECT, Heartbeat, JobRequest, JobResponse, Outcome, PROTOCOL,
    RESULT_SUBJECT, Resources, WORK_SUBJECT, WorkRequest, guest_of, stop_of, usual_priority,
};
use anyhow::Result;
use async_nats::{Client, ConnectOptions, StatusCode, Subject, jetstream};
use futures_util::{StreamExt, TryStreamExt};
use serde::Serialize;

const PAGE: &str = include_str!("../../../../web/status.html");
const BANS_BUCKET: &str = "alloy-bans";
/// What NATS adds before the names in that bucket.
const BANS_SUBJECT: &str = "$KV.alloy-bans.";
/// How long until the list of banned guests is asked for again, if it did not come.
const BANS_WAIT: Duration = Duration::from_secs(10);

/// A worker that has said nothing for this long is shown as gone. When a reply
/// gets lost, a worker only asks again after 10 seconds.
const WORKER_TIMEOUT: Duration = Duration::from_secs(15);
/// The lease of a job that was handed out before this program started.
const UNKNOWN_LEASE: Duration = Duration::from_secs(60);
/// How long a master that answered lately may take to answer again.
const MASTER_WAIT: Duration = Duration::from_millis(300);
/// For how long after an answer a master is taken to be there.
const MASTER_TIMEOUT: Duration = Duration::from_secs(2);
/// Replies that have not come after this long are not coming.
const REPLY_WAIT: Duration = Duration::from_secs(20);
const HOUR: Duration = Duration::from_secs(60 * 60);
const ENDS_KEPT: usize = 500;
const ENDS_SHOWN: usize = 50;
const MAX_ERROR_CHARS: usize = 2000;

/// How the jobs of a worker ended, since this program started.
#[derive(Clone, Default)]
struct Tally {
    done: u32,
    failed: u32,
    rejected: u32,
    stopped: u32,
    lost: u32,
    /// Running time of the done jobs whose start was seen, and how many they are.
    time: Duration,
    timed: u32,
    /// When the jobs of the last hour were done.
    recent: VecDeque<Instant>,
}

impl Tally {
    fn add(&mut self, other: Tally) {
        self.done += other.done;
        self.failed += other.failed;
        self.rejected += other.rejected;
        self.stopped += other.stopped;
        self.lost += other.lost;
        self.time += other.time;
        self.timed += other.timed;
        self.recent.extend(other.recent);
        self.recent.make_contiguous().sort();
    }
}

struct Worker {
    name: String,
    guest: Option<String>,
    limits: Resources,
    free: Resources,
    engines: Vec<Engine>,
    allow_install: bool,
    priority: u8,
    protocol: u32,
    seen: Instant,
    tally: Tally,
}

/// A job that a worker has. A job that runs twice has two of these.
struct Run {
    /// Session of the worker. `None` if the job was handed out before this
    /// program started, since heartbeats do not say who sent them.
    session: Option<String>,
    request: Option<JobRequest>,
    started: Option<Instant>,
    /// Counts from the last answer of the master, like in the worker.
    deadline: Instant,
    /// Whether the last heartbeat got no answer yet.
    unanswered: bool,
}

impl Run {
    fn lease(&self) -> Duration {
        let lease = |request: &JobRequest| Duration::from_millis(request.lease_ms);
        self.request.as_ref().map_or(UNKNOWN_LEASE, lease)
    }

    /// The code of a batch is in an object named after the batch.
    fn batch(&self) -> Option<&str> {
        self.request.as_ref()?.module.split('/').next()
    }
}

#[derive(Clone, Serialize)]
struct End {
    batch: Option<String>,
    job: String,
    attempt: u32,
    worker: String,
    /// `done`, `failed`, `rejected`, `stopped` or `lost`.
    status: &'static str,
    detail: String,
    seconds: Option<f64>,
    /// Seconds since 1970.
    at: u64,
}

/// Job id and attempt.
type RunId = (String, u32);

/// What a reply that has not come yet will answer.
enum Asked {
    Work {
        session: String,
    },
    Heartbeat(RunId),
    /// Whether a master is there, to answer the worker that waits for this reply.
    Master {
        waiting: Subject,
    },
}

/// Everything that the page shows.
#[derive(Default)]
struct Watch {
    /// By session.
    workers: HashMap<String, Worker>,
    runs: HashMap<RunId, Run>,
    /// The newest is the first.
    ends: VecDeque<End>,
    /// By the subject of the reply.
    asked: HashMap<String, (Asked, Instant)>,
    /// When a master last answered anyone.
    master: Option<Instant>,
    banned: Vec<String>,
}

impl Watch {
    /// Takes a message of the cluster into account.
    fn see(&mut self, subject: &str, reply: Option<&str>, payload: &[u8], now: Instant) {
        if let Some((asked, _)) = self.asked.remove(subject) {
            self.master = Some(now);
            match asked {
                Asked::Work { session } => {
                    if let Ok(Some(request)) = serde_json::from_slice(payload) {
                        self.hand_out(session, request, now);
                    }
                }
                Asked::Heartbeat(id) if payload == b"false" => {
                    let why = "the master does not want it anymore";
                    self.end(id, None, "stopped", why.into(), now);
                }
                Asked::Heartbeat(id) => {
                    if let Some(run) = self.runs.get_mut(&id) {
                        run.deadline = now + run.lease();
                        run.unanswered = false;
                    }
                }
                Asked::Master { .. } => {}
            }
            return;
        }
        if let Some(job) = stop_of(subject) {
            let ids: Vec<RunId> = (self.runs.keys().filter(|(id, _)| id == job))
                .cloned()
                .collect();
            for id in ids {
                let why = "the master does not want it anymore";
                self.end(id, None, "stopped", why.into(), now);
            }
            return;
        }
        let guest = guest_of(subject);
        let kind = subject.rsplit('.').next();
        let is = |other: &str| {
            subject == other || (guest.is_some() && kind == other.strip_prefix("alloy."))
        };
        let asked = if is(WORK_SUBJECT) {
            let Ok(request) = serde_json::from_slice::<WorkRequest>(payload) else {
                return;
            };
            let session = request.session.clone();
            self.meet(request, guest, now);
            Asked::Work { session }
        } else if is(HEARTBEAT_SUBJECT) {
            let Ok(beat) = serde_json::from_slice::<Heartbeat>(payload) else {
                return;
            };
            let id = (beat.job_id, beat.attempt);
            // It may have left the worker just before the job ended.
            if self.has_ended(&id) {
                return;
            }
            let run = self.runs.entry(id.clone()).or_insert(Run {
                session: None,
                request: None,
                started: None,
                deadline: now + UNKNOWN_LEASE,
                unanswered: true,
            });
            run.unanswered = true;
            let session = run.session.as_ref();
            if let Some(worker) = session.and_then(|session| self.workers.get_mut(session)) {
                worker.seen = now;
            }
            Asked::Heartbeat(id)
        } else if is(RESULT_SUBJECT) {
            if let Ok(response) = serde_json::from_slice::<JobResponse>(payload) {
                self.finish(response, now);
            }
            return;
        } else {
            return;
        };
        if let Some(reply) = reply {
            self.asked.insert(reply.into(), (asked, now));
        }
    }

    /// Returns the reply that a worker waits for, if this says that no master is
    /// there to send it.
    fn no_master(&mut self, subject: &str) -> Option<Subject> {
        let (Asked::Master { waiting }, _) = self.asked.remove(subject)? else {
            return None;
        };
        self.asked.remove(&*waiting)?;
        Some(waiting)
    }

    fn meet(&mut self, request: WorkRequest, guest: Option<&str>, now: Instant) {
        let session = request.session;
        let before = self.workers.remove(&session);
        let tally = before.map(|worker| worker.tally).unwrap_or_default();
        let worker = Worker {
            name: request.worker,
            guest: guest.map(str::to_string),
            limits: request.limits,
            free: request.free,
            engines: request.engines,
            allow_install: request.allow_install,
            // Masters do not look at the priority of a guest.
            priority: guest.map_or(request.priority, |_| usual_priority()),
            protocol: request.protocol,
            seen: now,
            tally,
        };
        self.workers.insert(session, worker);
    }

    fn hand_out(&mut self, session: String, request: JobRequest, now: Instant) {
        let id = (request.job_id.clone(), request.attempt);
        // Inputs may be big, and the page does not show them.
        let request = JobRequest {
            inline_input: None,
            ..request
        };
        let mut run = Run {
            session: Some(session),
            request: Some(request),
            started: Some(now),
            deadline: now,
            unanswered: false,
        };
        run.deadline = now + run.lease();
        self.runs.insert(id, run);
    }

    fn finish(&mut self, response: JobResponse, now: Instant) {
        let id = (response.job_id, response.attempt);
        // Workers send a result again until the master confirms it.
        if self.has_ended(&id) {
            return;
        }
        let (status, detail) = match response.outcome {
            Outcome::Success { .. } => ("done", String::new()),
            Outcome::Failed { reason, error } => ("failed", format!("{reason:?}: {error}")),
            Outcome::Rejected { error, .. } => ("rejected", error),
        };
        self.end(id, Some(response.session), status, detail, now);
        // The worker may not have asked for work yet since this program started.
        if let Some(end) = self.ends.front_mut() {
            end.worker = response.worker;
        }
    }

    fn has_ended(&self, (job, attempt): &RunId) -> bool {
        let mut ends = self.ends.iter();
        ends.any(|end| end.job == *job && end.attempt == *attempt)
    }

    fn end(
        &mut self,
        id: RunId,
        session: Option<String>,
        status: &'static str,
        detail: String,
        now: Instant,
    ) {
        let run = self.runs.remove(&id);
        let started = run.as_ref().and_then(|run| run.started);
        let time = started.map(|started| now - started);
        let batch = run.as_ref().and_then(Run::batch).map(str::to_string);
        let session = session.or(run.and_then(|run| run.session));
        let worker = session.and_then(|session| self.workers.get_mut(&session));
        let name = worker.as_ref().map(|worker| worker.name.clone());
        if let Some(Worker { tally, .. }) = worker {
            match status {
                "done" => {
                    tally.done += 1;
                    tally.recent.push_back(now);
                    if let Some(time) = time {
                        tally.time += time;
                        tally.timed += 1;
                    }
                }
                "failed" => tally.failed += 1,
                "rejected" => tally.rejected += 1,
                "stopped" => tally.stopped += 1,
                _ => tally.lost += 1,
            }
        }
        let since_1970 = SystemTime::now().duration_since(UNIX_EPOCH);
        self.ends.push_front(End {
            batch,
            job: id.0,
            attempt: id.1,
            worker: name.unwrap_or_default(),
            status,
            detail: detail.chars().take(MAX_ERROR_CHARS).collect(),
            seconds: time.map(|time| time.as_secs_f64()),
            at: since_1970.unwrap_or_default().as_secs(),
        });
        self.ends.truncate(ENDS_KEPT);
    }

    /// Starts the lease of every job again.
    fn hold(&mut self, now: Instant) {
        for run in self.runs.values_mut() {
            run.deadline = now + run.lease();
        }
    }

    /// Ends the jobs whose worker or master went silent, and forgets what is too old.
    fn expire(&mut self, now: Instant) {
        self.asked.retain(|_, (_, at)| *at + REPLY_WAIT > now);
        let lost = self.runs.iter().filter(|(_, run)| run.deadline <= now);
        let lost: Vec<_> = lost.map(|(id, run)| (id.clone(), run.unanswered)).collect();
        for (id, unanswered) in lost {
            // A master leaves when its batch is over, even if a copy still runs.
            let (status, why) = if unanswered {
                ("stopped", "the master does not answer")
            } else {
                let why = "the worker stopped responding, or never got the job";
                ("lost", why)
            };
            self.end(id, None, status, why.into(), now);
        }
        self.join_sessions(now);
        for worker in self.workers.values_mut() {
            let recent = &mut worker.tally.recent;
            while recent.front().is_some_and(|at| *at + HOUR < now) {
                recent.pop_front();
            }
        }
    }

    /// A worker that started again has a new session, and goes on with the numbers
    /// of the old one. That one stays until its last jobs are over.
    fn join_sessions(&mut self, now: Instant) {
        let online = |worker: &Worker| worker.seen + WORKER_TIMEOUT > now;
        let has_jobs = |session: &String| {
            let mut runs = self.runs.values();
            runs.any(|run| run.session.as_ref() == Some(session))
        };
        let gone = self.workers.iter();
        let gone = gone.filter(|(session, worker)| !online(worker) && !has_jobs(session));
        let gone: Vec<String> = gone.map(|(session, _)| session.clone()).collect();
        for session in gone {
            let old = &self.workers[&session];
            let same = |new: &Worker| new.name == old.name && new.guest == old.guest;
            let new = self.workers.iter();
            let mut new = new.filter(|(_, new)| online(new) && same(new));
            let Some(new) = new.next().map(|(session, _)| session.clone()) else {
                continue;
            };
            let old = self.workers.remove(&session);
            if let (Some(old), Some(new)) = (old, self.workers.get_mut(&new)) {
                new.tally.add(old.tally);
            }
        }
    }

    fn to_json(&self, connected: bool, now: Instant) -> serde_json::Value {
        let ago = |at: Instant| (now - at).as_secs_f64();
        let running = |session: &String| {
            let runs = self.runs.values();
            runs.filter(|run| run.session.as_ref() == Some(session))
                .count()
        };
        let workers = self.workers.iter().map(|(session, worker)| {
            let tally = &worker.tally;
            serde_json::json!({
                "session": session,
                "name": worker.name,
                "guest": worker.guest,
                "limits": worker.limits,
                "free": worker.free,
                "engines": worker.engines,
                "allow_install": worker.allow_install,
                "priority": worker.priority,
                // A master gives no jobs to a worker with another version.
                "same_protocol": worker.protocol == PROTOCOL,
                "online": worker.seen + WORKER_TIMEOUT > now,
                "seen": ago(worker.seen),
                "running": running(session),
                "done": tally.done,
                "done_last_hour": tally.recent.len(),
                "failed": tally.failed,
                "rejected": tally.rejected,
                "stopped": tally.stopped,
                "lost": tally.lost,
                "average": (tally.timed > 0).then(|| tally.time.as_secs_f64() / tally.timed as f64),
            })
        });
        let runs = self.runs.iter().map(|((job, attempt), run)| {
            let session = run.session.as_ref();
            let worker = session.and_then(|session| self.workers.get(session));
            let request = run.request.as_ref();
            serde_json::json!({
                "job": job,
                "attempt": attempt,
                "worker": worker.map(|worker| &worker.name),
                "batch": run.batch(),
                "resources": request.map(|request| request.resources),
                "timeout": request.map(|request| request.timeout_ms as f64 / 1000.0),
                "seconds": run.started.map(ago),
            })
        });
        serde_json::json!({
            "connected": connected,
            "master": self.master.map(ago),
            "banned": self.banned,
            "workers": workers.collect::<Vec<_>>(),
            "runs": runs.collect::<Vec<_>>(),
            "ends": self.ends.iter().take(ENDS_SHOWN).collect::<Vec<_>>(),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut arguments = std::env::args().skip(1);
    let master = arguments.next().unwrap_or("cluster/master".into());
    let server = arguments.next().unwrap_or("cluster/server".into());
    let address = arguments.next().unwrap_or("0.0.0.0:8444".into());
    if master.starts_with('-') {
        eprintln!(
            "Usage: alloy-status [MASTER] [SERVER] [ADDRESS]\n\n\
             Serves a page that shows the workers and the jobs of the cluster. MASTER is the\n\
             folder with the files of a master, and is `cluster/master` if left out. SERVER\n\
             has the certificate of the server, and is `cluster/server` if left out. ADDRESS\n\
             is where to listen, and is `0.0.0.0:8444` if left out."
        );
        std::process::exit(2);
    }
    // See `answer_when_idle`. The server may start after this program.
    let client = connect_with(Path::new(&master), true, ConnectOptions::no_echo).await?;
    let watch = Arc::new(Mutex::new(Watch::default()));
    tokio::spawn(listen(client.clone(), watch.clone()));
    let respond = move |path: &str| respond(path, &client, &watch);
    serve(Path::new(&server), &address, "status", respond).await
}

async fn listen(client: Client, watch: Arc<Mutex<Watch>>) {
    // One subscription, because the messages of two would come out of order.
    // shortcut: this also brings the inputs and outputs of the jobs to this machine.
    // Let masters and workers publish their state if that is too much traffic.
    let mut messages = match client.subscribe(">").await {
        Ok(messages) => messages,
        Err(error) => return log(format!("alloy: could not listen to the cluster: {error}")),
    };
    let (reader, bans) = (client.clone(), watch.clone());
    tokio::spawn(async move {
        // The server may be away, or no master has connected yet.
        while !read_bans(&reader, &bans).await {
            tokio::time::sleep(BANS_WAIT).await;
        }
    });
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        let message = tokio::select! {
            message = messages.next() => message,
            _ = tick.tick() => {
                let (mut watch, now) = (watch.lock().unwrap(), Instant::now());
                // Without the server nobody is heard, but the jobs go on.
                if !is_connected(&client) {
                    watch.hold(now);
                }
                watch.expire(now);
                continue;
            }
        };
        let Some(message) = message else { return };
        if message.status == Some(StatusCode::NO_RESPONDERS) {
            let waiting = watch.lock().unwrap().no_master(&message.subject);
            if let Some(reply) = waiting {
                let _ = client.publish(reply, "null".into()).await;
            }
            continue;
        }
        let subject = message.subject.as_str();
        if subject.starts_with(BANS_SUBJECT) {
            let (client, watch) = (client.clone(), watch.clone());
            tokio::spawn(async move { read_bans(&client, &watch).await });
            continue;
        }
        let reply = message.reply.as_ref();
        let asks_for_work = {
            let mut watch = watch.lock().unwrap();
            let reply = reply.map(|reply| reply.as_str());
            watch.see(subject, reply, &message.payload, Instant::now());
            let asked = reply.and_then(|reply| watch.asked.get(reply));
            matches!(asked, Some((Asked::Work { .. }, _)))
        };
        if let (true, Some(reply)) = (asks_for_work, message.reply) {
            tokio::spawn(answer_when_idle(client.clone(), watch.clone(), reply));
        }
    }
}

/// Answers a worker that no master hears.
///
/// Without a master, NATS tells workers at once that nobody listens, and they ask
/// again soon. It does not when this program listens, and a worker would wait
/// for 10 seconds, and miss the start of a batch.
// shortcut: two of these programs take each other for a master, and the workers
// wait again. Let masters and workers publish their state if that matters.
async fn answer_when_idle(client: Client, watch: Arc<Mutex<Watch>>, reply: Subject) {
    // This asks at once if it can, since a master may come in the meantime.
    let master = watch.lock().unwrap().master;
    if master.is_some_and(|at| at.elapsed() < MASTER_TIMEOUT) {
        tokio::time::sleep(MASTER_WAIT).await;
    }
    let question = client.new_inbox();
    {
        let mut watch = watch.lock().unwrap();
        if !watch.asked.contains_key(&*reply) {
            return;
        }
        let asked = Asked::Master {
            waiting: reply.clone(),
        };
        watch
            .asked
            .insert(question.clone(), (asked, Instant::now()));
    }
    // Nobody can give a job to a worker that has nothing. The connection does not
    // hear itself, so NATS says whether there is a master, and `listen` gets it.
    let request = WorkRequest {
        protocol: PROTOCOL,
        worker: "status page".into(),
        session: "status page".into(),
        limits: Resources::default(),
        allow_install: false,
        engines: Vec::new(),
        free: Resources::default(),
        priority: usual_priority(),
    };
    let request = serde_json::to_vec(&request).expect("requests are valid JSON");
    let _ = client
        .publish_with_reply(WORK_SUBJECT, question.clone(), request.into())
        .await;
    // A master that came between the worker and the question answers only the
    // question. One that heard the worker answers it first.
    tokio::time::sleep(MASTER_WAIT).await;
    let unheard = {
        let mut watch = watch.lock().unwrap();
        !watch.asked.contains_key(&*question) && watch.asked.remove(&*reply).is_some()
    };
    if unheard {
        let _ = client.publish(reply, "null".into()).await;
    }
}

/// Reads which guests get no jobs. Returns whether there is such a list.
async fn read_bans(client: &Client, watch: &Mutex<Watch>) -> bool {
    let context = jetstream::new(client.clone());
    let Ok(store) = context.get_key_value(BANS_BUCKET).await else {
        return false;
    };
    let Ok(keys) = store.keys().await else {
        return false;
    };
    let Ok(mut banned) = keys.try_collect::<Vec<_>>().await else {
        return false;
    };
    banned.sort();
    watch.lock().unwrap().banned = banned;
    true
}

fn respond(path: &str, client: &Client, watch: &Mutex<Watch>) -> Vec<u8> {
    let (status, kind, body) = match path {
        "/" => ("200 OK", "text/html; charset=utf-8", PAGE.into()),
        "/state" => {
            let connected = is_connected(client);
            let state = watch.lock().unwrap().to_json(connected, Instant::now());
            ("200 OK", "application/json", state.to_string())
        }
        _ => ("404 Not Found", "text/plain", "not found".into()),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: {kind}\r\n\
         Content-Length: {}\r\n\
         Cache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\n\
         Content-Security-Policy: default-src 'none'; connect-src 'self'; img-src data:; \
         style-src 'unsafe-inline'; script-src 'unsafe-inline'; frame-ancestors 'none'\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    response.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_core::protocol::stop_subject;

    const LEASE: Duration = Duration::from_secs(30);

    fn ask(watch: &mut Watch, session: &str, reply: &str, now: Instant) {
        let request = WorkRequest {
            protocol: PROTOCOL,
            worker: "mac".into(),
            session: session.into(),
            limits: Resources::default(),
            allow_install: false,
            engines: vec![Engine::Wasm],
            free: Resources::default(),
            priority: usual_priority(),
        };
        let request = serde_json::to_vec(&request).unwrap();
        watch.see(WORK_SUBJECT, Some(reply), &request, now);
    }

    fn give(watch: &mut Watch, reply: &str, job: &str, now: Instant) {
        let request = serde_json::json!({
            "job_id": job, "attempt": 1, "module": "batch/module", "environment": null, "inputs": [],
            "resources": Resources::default(), "timeout_ms": 1000, "lease_ms": 30000,
        });
        watch.see(reply, None, request.to_string().as_bytes(), now);
    }

    fn beat(watch: &mut Watch, job: &str, wanted: &str, now: Instant) {
        let beat = serde_json::json!({ "job_id": job, "attempt": 1 });
        watch.see(
            HEARTBEAT_SUBJECT,
            Some("beat"),
            beat.to_string().as_bytes(),
            now,
        );
        watch.see("beat", None, wanted.as_bytes(), now);
    }

    fn finish(watch: &mut Watch, job: &str, now: Instant) {
        let response = serde_json::json!({
            "job_id": job, "attempt": 1, "worker": "mac", "session": "one",
            "status": "SUCCESS", "output": "",
        });
        watch.see(
            RESULT_SUBJECT,
            Some("result"),
            response.to_string().as_bytes(),
            now,
        );
    }

    #[test]
    fn follows_a_job_from_worker_to_result() {
        let (mut watch, now) = (Watch::default(), Instant::now());
        ask(&mut watch, "one", "reply", now);
        give(&mut watch, "reply", "a", now);
        assert_eq!(watch.to_json(true, now)["workers"][0]["running"], 1);

        let later = now + Duration::from_secs(20);
        beat(&mut watch, "a", "true", later);
        watch.expire(now + LEASE);
        assert_eq!(watch.runs.len(), 1);

        // The result comes twice, and a late heartbeat does not bring the job back.
        finish(&mut watch, "a", later);
        finish(&mut watch, "a", later);
        beat(&mut watch, "a", "true", later);
        let state = watch.to_json(true, later);
        assert_eq!(state["runs"], serde_json::json!([]));
        assert_eq!(state["workers"][0]["done"], 1);
        assert_eq!(state["workers"][0]["average"], 20.0);
        assert_eq!(state["ends"][0]["worker"], "mac");
        assert_eq!(state["ends"][0]["batch"], "batch");
    }

    #[test]
    fn result_names_a_worker_that_was_not_seen_yet() {
        let mut watch = Watch::default();
        finish(&mut watch, "a", Instant::now());
        assert_eq!(watch.ends[0].worker, "mac");
    }

    #[test]
    fn tells_lost_jobs_from_stopped_ones() {
        let (mut watch, now) = (Watch::default(), Instant::now());
        for job in ["never got there", "copy", "told at once"] {
            ask(&mut watch, "one", "reply", now);
            give(&mut watch, "reply", job, now);
        }
        beat(&mut watch, "copy", "false", now);
        watch.see(&stop_subject(None, "told at once"), None, b"", now);
        assert_eq!(watch.runs.len(), 1);
        watch.expire(now + LEASE);
        let tally = &watch.workers["one"].tally;
        assert_eq!((tally.stopped, tally.lost), (2, 1));
    }

    #[test]
    fn jobs_are_not_lost_while_the_server_is_away() {
        let (mut watch, now) = (Watch::default(), Instant::now());
        ask(&mut watch, "one", "reply", now);
        give(&mut watch, "reply", "a", now);
        watch.hold(now + LEASE);
        watch.expire(now + LEASE);
        finish(&mut watch, "a", now + LEASE);
        assert_eq!(watch.workers["one"].tally.done, 1);
    }

    #[test]
    fn job_whose_master_left_ends_with_the_lease_and_is_not_lost() {
        let (mut watch, now) = (Watch::default(), Instant::now());
        for job in ["copy", "worker left"] {
            ask(&mut watch, "one", "reply", now);
            give(&mut watch, "reply", job, now);
            beat(&mut watch, job, "true", now);
        }
        // The worker goes on until the lease ends, but nobody answers it.
        let unheard = serde_json::json!({ "job_id": "copy", "attempt": 1 }).to_string();
        let later = now + LEASE * 2 / 3;
        watch.see(HEARTBEAT_SUBJECT, Some("beat"), unheard.as_bytes(), later);
        watch.expire(later);
        assert_eq!(watch.runs.len(), 2);
        watch.expire(now + LEASE);
        assert_eq!(watch.runs.len(), 0);
        let tally = &watch.workers["one"].tally;
        assert_eq!((tally.stopped, tally.lost), (1, 1));
    }

    #[test]
    fn worker_that_starts_again_keeps_its_numbers() {
        let (mut watch, now) = (Watch::default(), Instant::now());
        ask(&mut watch, "one", "reply", now);
        finish(&mut watch, "a", now);
        // It starts again before anyone could notice that it left, with a job that
        // nobody will finish.
        ask(&mut watch, "one", "reply", now);
        give(&mut watch, "reply", "b", now);
        ask(&mut watch, "two", "reply", now);
        watch.expire(now + WORKER_TIMEOUT / 2);
        assert_eq!(watch.workers.len(), 2);

        let later = now + LEASE;
        ask(&mut watch, "two", "reply", later);
        watch.expire(later);
        assert_eq!(watch.workers.len(), 1);
        let tally = &watch.workers["two"].tally;
        assert_eq!((tally.done, tally.lost, tally.recent.len()), (1, 1, 1));

        // A worker that is away stays, if no other has its name.
        watch.expire(later + LEASE);
        assert_eq!(watch.workers.len(), 1);
    }

    #[test]
    fn guests_are_known_by_their_subject() {
        let (mut watch, now) = (Watch::default(), Instant::now());
        let request = br#"{"worker":"phone","session":"s","allow_install":false,
            "limits":{"threads":1,"ram_mb":1,"disk_mb":1},
            "free":{"threads":1,"ram_mb":1,"disk_mb":1}}"#;
        watch.see("alloy.guest.ana.work", Some("_INBOX_ana.1"), request, now);
        assert_eq!(watch.workers["s"].guest.as_deref(), Some("ana"));
        give(&mut watch, "_INBOX_ana.1", "a", now);
        assert_eq!(watch.runs.len(), 1);
    }
}
