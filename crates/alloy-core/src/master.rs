use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow};
use async_nats::jetstream::object_store::ObjectStore;
use async_nats::{Client, Subscriber};
use futures_util::StreamExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::protocol::{
    JobRequest, JobResponse, Outcome, RESULT_SUBJECT, WORK_SUBJECT, get, open_store, put,
};

type Output = Result<Vec<u8>>;

struct Job {
    request: JobRequest,
    index: usize,
    sender: mpsc::UnboundedSender<(usize, Output)>,
}

// shortcut: a job whose worker disappears stays in `running` forever,
// add leases before running workers on machines that can go away.
#[derive(Default)]
struct Queue {
    pending: VecDeque<Job>,
    running: HashMap<String, Job>,
}

/// Connection to the cluster. It hands jobs to the workers that ask for them.
pub struct Cluster {
    store: ObjectStore,
    queue: Arc<Mutex<Queue>>,
    tasks: [JoinHandle<()>; 2],
}

impl Cluster {
    pub async fn connect(url: &str) -> Result<Arc<Self>> {
        let client = async_nats::connect(url).await?;
        let store = open_store(&client).await?;
        let queue = Arc::new(Mutex::new(Queue::default()));

        let results = client.subscribe(RESULT_SUBJECT).await?;
        // The queue group sends each request to a single master, so two scripts
        // running at the same time never hand two jobs to the same request.
        let requests = client
            .queue_subscribe(WORK_SUBJECT, "masters".into())
            .await?;

        let tasks = [
            tokio::spawn(collect_results(results, store.clone(), queue.clone())),
            tokio::spawn(hand_out_jobs(requests, client, queue.clone())),
        ];
        Ok(Arc::new(Self {
            store,
            queue,
            tasks,
        }))
    }

    /// Runs `module` once per input.
    pub async fn map(self: &Arc<Self>, module: &[u8], inputs: &[Vec<u8>]) -> Result<Batch> {
        let module_name = format!("{}/module", Uuid::new_v4());
        put(&self.store, &module_name, module).await?;

        let (sender, receiver) = mpsc::unbounded_channel();
        for (index, input) in inputs.iter().enumerate() {
            let job_id = Uuid::new_v4().to_string();
            let input_name = format!("{job_id}/input");
            put(&self.store, &input_name, input).await?;
            let request = JobRequest {
                job_id,
                module: module_name.clone(),
                inputs: vec![input_name],
            };
            self.queue.lock().unwrap().pending.push_back(Job {
                request,
                index,
                sender: sender.clone(),
            });
        }
        Ok(Batch {
            _cluster: self.clone(),
            receiver,
            ready: BTreeMap::new(),
            next: 0,
        })
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Outputs of one `map` call, in the same order as its inputs.
pub struct Batch {
    // Keeps the cluster serving jobs while there are outputs to wait for.
    _cluster: Arc<Cluster>,
    receiver: mpsc::UnboundedReceiver<(usize, Output)>,
    ready: BTreeMap<usize, Output>,
    next: usize,
}

impl Batch {
    /// Waits for the next output, or returns `None` after the last one.
    /// Safe to cancel: no output is lost if the future is dropped.
    pub async fn next(&mut self) -> Option<Output> {
        loop {
            if let Some(output) = self.ready.remove(&self.next) {
                self.next += 1;
                return Some(output);
            }
            let (index, output) = self.receiver.recv().await?;
            self.ready.insert(index, output);
        }
    }
}

async fn hand_out_jobs(mut requests: Subscriber, client: Client, queue: Arc<Mutex<Queue>>) {
    while let Some(message) = requests.next().await {
        let Some(reply) = message.reply else { continue };
        let request = next_job(&mut queue.lock().unwrap());
        let body = serde_json::to_vec(&request).expect("job requests are valid JSON");
        if let Err(error) = client.publish(reply, body.into()).await {
            eprintln!("alloy: could not hand out a job: {error}");
        }
    }
}

fn next_job(queue: &mut Queue) -> Option<JobRequest> {
    while let Some(job) = queue.pending.pop_front() {
        // Skip jobs from batches that nobody is reading anymore.
        if job.sender.is_closed() {
            continue;
        }
        let request = job.request.clone();
        queue.running.insert(request.job_id.clone(), job);
        return Some(request);
    }
    None
}

async fn collect_results(mut results: Subscriber, store: ObjectStore, queue: Arc<Mutex<Queue>>) {
    while let Some(message) = results.next().await {
        let response: JobResponse = match serde_json::from_slice(&message.payload) {
            Ok(response) => response,
            Err(error) => {
                eprintln!("alloy: ignoring an invalid result: {error}");
                continue;
            }
        };
        // Unknown jobs are duplicates or belong to another master.
        let Some(job) = queue.lock().unwrap().running.remove(&response.job_id) else {
            continue;
        };
        let store = store.clone();
        tokio::spawn(async move {
            let mut used = job.request.inputs;
            let output = match response.outcome {
                Outcome::Success { output } => {
                    let data = get(&store, &output).await;
                    used.push(output);
                    data
                }
                Outcome::Failed { error } => Err(anyhow!("job {} failed:\n{error}", job.index)),
            };
            // The receiver is gone if the caller stopped reading the batch.
            let _ = job.sender.send((job.index, output));
            for name in used {
                // Best effort: the store expires what is left behind.
                let _ = store.delete(name).await;
            }
        });
    }
}
