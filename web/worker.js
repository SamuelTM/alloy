// Asks the master for jobs that fit what this device gives, and runs them.
//
// It speaks like the worker in Rust (see protocol.rs), but only runs WebAssembly
// jobs: each one in a thread of its own, inside the sandbox of the browser.

import { Objm, jetstream, nkeyAuthenticator, wsconnect } from "./nats.js";
import { OverLimit, PAGE, limit } from "./wasm.js";

const PROTOCOL = 2;
const JOBS_BUCKET = "alloy-jobs";
const OUTPUTS_BUCKET = "alloy-outputs";
/** Outputs up to this size travel inside the message. */
const INLINE_LIMIT = 256 * 1024;

const IDLE_WAIT = 500;
const REQUEST_WAIT = 10_000;
/** How long the master may take to confirm a result, each time and in total. */
const REPORT_WAIT = 2000;
const REPORT_TIME = 20_000;
/** How long a page that was told to stop takes at most to give its jobs back. */
const LEAVE_TIME = 4000;
/** A server that answers none of three pings is away. This must take less than a lease. */
const PING_INTERVAL = 5000;
/** About 24 days. A browser takes a longer timer as one that is over at once. */
const MAX_TIMER = 2 ** 31 - 1;
const MAX_MODULES = 32;
const MAX_ERROR_CHARS = 8000;
/** Jobs use no disk here, so any amount that one declares fits. */
const DISK_MB = 1_000_000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const megabytes = (bytes) => (bytes / 2 ** 20).toFixed(1);

const fromText = (text) => Uint8Array.from(atob(text), (char) => char.charCodeAt(0));

function toText(bytes) {
  let chars = "";
  // In pieces, because a call takes a limited number of arguments.
  for (let at = 0; at < bytes.length; at += 0x8000) {
    chars += String.fromCharCode(...bytes.subarray(at, at + 0x8000));
  }
  return btoa(chars);
}

const failed = (reason, error) => ({ status: "FAILED", reason, error: error.slice(-MAX_ERROR_CHARS) });

/** The node is to blame, and another one may be able to run the job. */
const rejected = (error, transient) => ({
  status: "REJECTED",
  error: String(error.message ?? error).slice(-MAX_ERROR_CHARS),
  transient,
});

async function get(store, name) {
  const data = await store.getBlob(name);
  if (!data) throw new Error(`${name} does not exist`);
  return data;
}

/**
 * Connects and takes jobs until `stop` is called. `settings` has `server`, `key`,
 * `name`, `max_threads` and `max_ram_mb`. `log` gets one line for each event.
 */
export async function start(settings, log) {
  // The key of a guest starts with its name. A guest has subjects of its own,
  // gets its replies in a place of its own, and cannot use the stores.
  const [seed, guest] = settings.key.split(".").reverse();
  const subject = (name) => (guest ? `alloy.guest.${guest}.${name}` : `alloy.${name}`);
  const inbox = guest ? `_INBOX_${guest}` : "_INBOX";
  const client = await wsconnect({
    servers: settings.server,
    authenticator: nkeyAuthenticator(new TextEncoder().encode(seed)),
    inboxPrefix: inbox,
    // The server or the network may be away for a long time.
    maxReconnectAttempts: -1,
    pingInterval: PING_INTERVAL,
  });
  // The stores do not exist until the first master connects, so they are not checked.
  const stores = new Objm(jetstream(client, { checkAPI: false }));
  const jobs = await stores.open(JOBS_BUCKET, false);
  const outputs = await stores.open(OUTPUTS_BUCKET, false);

  /** Downloads an object of a job. The master gives it to a guest, in pieces. */
  async function load(name) {
    if (!guest) return get(jobs, name);
    const parts = [];
    for (let size = 1, offset = 0; offset < size; ) {
      const request = JSON.stringify({ object: name, offset });
      const reply = (await client.request(subject("fetch"), request, { timeout: REQUEST_WAIT })).json();
      const part = fromText(reply.data);
      if (!part.length && offset < reply.size) throw new Error(`${name} came incomplete`);
      parts.push(part);
      offset += part.length;
      size = reply.size;
    }
    return new Uint8Array(await new Blob(parts).arrayBuffer());
  }

  /** Changes every time the worker starts. */
  const session = crypto.randomUUID();
  const limits = { threads: settings.max_threads, ram_mb: settings.max_ram_mb, vram_mb: 0, disk_mb: DISK_MB };
  /**
   * Each has `job`, `crowded` if the browser has no room for it, `starting` until its
   * module has its memory, and while the module runs: `thread`, `memory` and `size`.
   */
  const running = new Set();
  /** The MB of the last job, if it got what others like it used instead of what it declared. */
  let known = 0;
  /** Code of the latest batches by object name, as downloaded and as compiled. */
  const modules = new Map();
  const compiled = new Map();
  /** Whether the page can see the memory of a job while it runs. */
  let shared = globalThis.crossOriginIsolated === true;
  const counts = { done: 0, failed: 0 };
  let stopped = false;
  /** Without the server, silence says nothing about the master. */
  let connected = true;
  let wake = () => {};
  /** Ends every job, now and later, with what it gets. */
  let leave;
  const left = new Promise((resolve) => {
    leave = resolve;
  });

  (async () => {
    for await (const status of client.status()) {
      if (status.type === "disconnect") {
        connected = false;
        log("the connection dropped, trying again");
      }
      if (status.type === "reconnect") {
        connected = true;
        log("connected again");
      }
    }
  })();

  async function serve() {
    while (!stopped) {
      const job = await askForJob();
      if (job) {
        const ram = job.resources.ram_mb;
        known = job.declared_mb ? ram : 0;
        // A job that runs alone has no room to wait for.
        const crowded = !hasRoom(ram) && known > 0 && running.size > 0;
        const run = { job, crowded, starting: !crowded, size: 0 };
        running.add(run);
        run.finished = handle(run).finally(() => {
          running.delete(run);
          wake();
        });
        continue;
      }
      // Ask again after a while, or as soon as a job frees its resources.
      await new Promise((resolve) => {
        wake = resolve;
        setTimeout(resolve, IDLE_WAIT);
      });
    }
  }

  /**
   * Whether the browser has blocks of addresses for the memories of jobs of these MB,
   * besides those of the jobs that are starting. This uses no RAM, and makes a
   * browser that has no such blocks free the memory of the jobs that ended.
   */
  function hasRoom(...sizes) {
    // An older browser would keep the blocks.
    if (!ArrayBuffer.prototype.transferToFixedLength) return true;
    const starting = [...running].filter((run) => run.starting).map((run) => run.job.resources.ram_mb);
    const blocks = [];
    try {
      for (const size of [...starting, ...sizes]) {
        blocks.push(new ArrayBuffer(0, { maxByteLength: size * 2 ** 20 }));
      }
      return true;
    } catch {
      return false;
    } finally {
      for (const block of blocks) block.transferToFixedLength(0);
    }
  }

  /** Returns nothing when there is no job that fits or no master to answer. */
  async function askForJob() {
    const free = { ...limits };
    for (const { job } of running) {
      free.threads = Math.max(free.threads - job.resources.threads, 0);
      free.ram_mb = Math.max(free.ram_mb - job.resources.ram_mb, 0);
    }
    // A job uses what others like it used. Without a block for all of it, the browser
    // starts it in a smaller one, and the job stops long after, when it needs more.
    if (known && running.size && !hasRoom(known)) free.ram_mb = Math.min(free.ram_mb, known - 1);
    const request = {
      protocol: PROTOCOL,
      worker: settings.name,
      session,
      limits,
      allow_install: false,
      engines: ["wasm"],
      free,
    };
    try {
      const answer = await client.request(subject("work"), JSON.stringify(request), { timeout: REQUEST_WAIT });
      const job = answer.json();
      // With less, more jobs may fit. If each free thread has room for all that the job
      // declared, that only makes it start again when it needs more.
      const all = Array(free.threads).fill(job?.declared_mb);
      if (job?.declared_mb * free.threads <= free.ram_mb && hasRoom(...all)) {
        job.resources.ram_mb = job.declared_mb;
        delete job.declared_mb;
      }
      return job;
    } catch {
      return null;
    }
  }

  /** Runs the job while keeping its lease, and reports how it went. */
  async function handle(run) {
    const { job } = run;
    const start = performance.now();
    // Errors that get here come from the network, and may not happen again.
    const work = runJob(run).catch((error) => rejected(error, true));
    // Without this message, the answer to the next heartbeat says the same.
    let stops;
    const told = new Promise((resolve) => {
      const callback = (error) => error || resolve("the master does not want it anymore");
      stops = client.subscribe(`${inbox}.stop.${job.job_id}`, { callback });
    });
    const outcome = await Promise.race([work, sendHeartbeats(run), told, left]);
    run.done = true;
    stops.unsubscribe();
    run.thread?.terminate();
    if (typeof outcome === "string") {
      log(`${job.job_id} stopped: ${outcome}`);
      return;
    }
    const status = { SUCCESS: "done", FAILED: `failed (${outcome.reason})`, REJECTED: `rejected: ${outcome.error}` };
    log(`${job.job_id} ${status[outcome.status]} in ${((performance.now() - start) / 1000).toFixed(1)}s`);
    counts[outcome.status === "SUCCESS" ? "done" : "failed"] += 1;

    const response = { job_id: job.job_id, attempt: job.attempt, worker: settings.name, session, ...outcome };
    if (!(await report(job, JSON.stringify(response)))) {
      // The lease will end, and the job will run again somewhere.
      log(`could not report ${job.job_id}`);
    }
  }

  /** Sends the result until the master confirms it, and waits for a server that is away. */
  async function report(job, body) {
    // Masters before version 2 do not confirm.
    if (job.protocol < 2) {
      client.publish(subject("results"), body);
      return true;
    }
    for (let since = performance.now(); performance.now() - since < REPORT_TIME && !client.isClosed(); ) {
      if (connected) {
        try {
          await client.request(subject("results"), body, { timeout: REPORT_WAIT });
          return true;
        } catch {}
      } else {
        since = performance.now();
      }
      // The master may still be connecting again.
      await sleep(IDLE_WAIT);
    }
    return false;
  }

  /** Keeps the lease of the job. Only returns a reason when the job must stop. */
  async function sendHeartbeats(run) {
    const { job } = run;
    const body = JSON.stringify({ job_id: job.job_id, attempt: job.attempt });
    const lease = job.lease_ms;
    let answered = performance.now();
    for (;;) {
      await sleep(lease / 3);
      if (run.done) return;
      try {
        const answer = await client.request(subject("heartbeat"), body, { timeout: lease / 3 });
        if (answer.string() === "false") return "the master does not want it anymore";
        answered = performance.now();
      } catch {
        // The master cannot hear this worker, and may still want the job.
        if (!connected) answered = performance.now();
        // By now the master has given the job to another worker, or is gone.
        if (performance.now() - answered >= lease) return "the master does not answer";
      }
    }
  }

  /** Returns the outcome of the job. Throws what the network fails at. */
  async function runJob(run) {
    const { job } = run;
    // A master older than the list of engines does not look at it.
    if (job.engine !== "wasm") return rejected("this node only runs wasm jobs", false);
    const inline = job.inline_input ?? null;
    if (job.inputs.length + (inline === null ? 0 : 1) !== 1) return rejected("a wasm job takes one input", false);

    const [code, input] = await Promise.all([
      moduleOf(job.module),
      inline === null ? load(job.inputs[0]) : fromText(inline),
    ]);
    const result = await execute(run, code, input);
    if (!result.output) return result;
    const { output, size } = result;
    // The memory of a module never shrinks, so this is the most that it had.
    const success = { status: "SUCCESS", used_mb: Math.ceil(size / 2 ** 20) };
    if (output.length <= INLINE_LIMIT) return { ...success, output: "", data: toText(output) };
    if (guest) return rejected("the output is too big for a guest, which sends it inside the message", false);
    // Each attempt has its own name, so a slow worker cannot replace an output.
    const name = `${job.job_id}/output-${job.attempt}`;
    await outputs.putBlob({ name }, output);
    return { ...success, output: name };
  }

  /** All jobs of a batch have the same code, so it is only downloaded for the first. */
  function moduleOf(name) {
    if (!modules.has(name)) {
      // Old batches are not coming back.
      if (modules.size >= MAX_MODULES) modules.clear();
      const code = load(name);
      code.catch(() => modules.delete(name));
      modules.set(name, code);
    }
    return modules.get(name);
  }

  /** Compiles the module of a batch for its first job only. */
  function compile(name, code, pages, share) {
    const key = `${name} ${pages} ${share}`;
    if (!compiled.has(key)) {
      if (compiled.size >= MAX_MODULES) compiled.clear();
      const compiling = (async () => {
        const { code: limited, max } = limit(code, pages, share);
        return { module: await WebAssembly.compile(limited), max };
      })();
      compiling.catch(() => compiled.delete(key));
      compiled.set(key, compiling);
    }
    return compiled.get(key);
  }

  /** Returns the output of the module and the size of its memory, or how the job failed. */
  async function execute(run, code, input) {
    const { job } = run;
    const ram = job.resources.ram_mb;
    const pages = Math.min(ram * 16, 65536);
    // Another node may have the room, and this one may have it later.
    const refused = (error) =>
      rejected(`this browser has no room for the memory of the job to grow to ${ram} MB: ${error}`, true);
    const over = () => failed("RESOURCE_LIMIT_EXCEEDED", `needed more than the ${ram} MB of RAM that it had`);
    if (run.crowded) return refused("the other jobs of this page use it");
    // A browser may refuse a shared memory, or leave it no room to grow: it cannot
    // move, and a browser of 32 bits runs out of addresses long before the device
    // runs out of RAM. Then the module runs without one.
    for (let share = shared; ; share = false) {
      let message;
      try {
        const { module, max } = await compile(job.module, code, pages, share);
        message = run.done ? { invalid: "stopped" } : await inThread(run, module, max, input, share);
      } catch (error) {
        if (error instanceof OverLimit) return over();
        message = { invalid: String(error), refused: error instanceof RangeError };
      }
      if (share && (message.invalid || message.refused || message.unstarted)) continue;
      // The job did not run, so it does not lose an attempt. Without this, a
      // browser that starts no thread fails every job of the batch in seconds.
      if (message.unstarted) {
        return rejected(`this browser could not start the thread of the job: ${message.unstarted}`, true);
      }
      if (message.invalid) {
        if (message.refused) return refused(message.invalid);
        return failed("EXCEPTION", `invalid module: ${message.invalid}`);
      }
      if (shared && !share) {
        shared = false;
        log("this browser does not share the memory of a job, so its size is only known when the job ends");
      }
      if (message.timeout) return failed("TIMEOUT", `ran for more than ${job.timeout_ms / 1000}s`);
      if (message.output) return message;
      // shortcut: a browser does not say that it refused a growth, so only a job
      // that stopped with its memory full counts as over the limit. One that
      // asked for a lot at once counts as an exception, and one that stopped for
      // another reason counts as refused if the browser is short of memory. Count
      // the refusals if that matters, by rewriting the `memory.grow` of the module.
      if (message.size >= pages * PAGE) return over();
      if (message.refused) return refused(message.error);
      return failed("EXCEPTION", `${message.error}\nmemory in use: ${megabytes(message.size)} of ${ram} MB`);
    }
  }

  /** Runs the module in a new thread. Returns the last message of that thread. */
  function inThread(run, module, max, input, share) {
    const thread = new Worker(new URL("./job.js", import.meta.url));
    let timer;
    let began = false;
    const last = new Promise((resolve) => {
      timer = setTimeout(() => resolve({ timeout: true }), Math.min(run.job.timeout_ms, MAX_TIMER));
      thread.onmessage = ({ data }) => {
        if (!("started" in data)) return resolve(data);
        began = true;
        run.starting = false;
        run.size = data.started;
        run.memory = data.memory;
      };
      // The thread could not start, or could not send the shared memory. A browser
      // gives no reason when it has no memory for the thread or cannot load its code.
      thread.onerror = (event) => {
        const error = event.message || "the browser gave no reason";
        resolve(began ? { invalid: error } : { unstarted: error });
      };
      thread.onmessageerror = () => resolve({ invalid: "the thread of the job sent what the page cannot read" });
    });
    run.thread = thread;
    // The input moves to the thread, unless the module may run again without sharing.
    thread.postMessage({ module, max, input, shared: share }, share ? [] : [input.buffer]);
    return last.finally(() => {
      clearTimeout(timer);
      thread.terminate();
      run.memory = null;
      run.thread = null;
      run.size = 0;
    });
  }

  const serving = serve();
  return {
    /** Resolves when the connection is closed for good, with the error if there is one. */
    closed: client.closed(),
    /** What the running jobs use right now. */
    usage() {
      const usage = { jobs: running.size, threads: 0, bytes: 0, live: shared, ...counts };
      for (const run of running) {
        usage.threads += run.job.resources.threads;
        usage.bytes += run.memory ? run.memory.buffer.byteLength : run.size;
      }
      return usage;
    },
    /** Gives the jobs back, so that other workers get them at once. */
    async stop() {
      stopped = true;
      wake();
      leave(rejected("the page was told to stop", true));
      const over = serving.then(() => Promise.all([...running].map((run) => run.finished)));
      await Promise.race([over, sleep(LEAVE_TIME)]);
      await client.close();
    },
  };
}
