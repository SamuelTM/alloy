# alloy

alloy turns the computers you already have into a small cluster. You write a
Python function, or a job in Rust, and alloy runs it many times at once, spread
across your Windows, Linux and macOS machines.

It suits work that splits into independent pieces: simulations, rendering,
parameter searches, batch processing.

- **You set the limits.** Each machine offers only the CPU, memory and disk you choose.
- **Machines can come and go.** If one drops out, another picks up its jobs.
- **Packages install themselves.** Machines that allow it set up what a job needs.

> [!WARNING]
> alloy is young, and Python jobs are not sandboxed. Such a job can read and change
> files on the machine that runs it, so only use computers you own.

## What it looks like

Put the work in a file with a function called `run`. It gets the paths of its
input files and returns bytes:

```python
# primes.py
def run(inputs):
    start = int(open(inputs[0]).read())
    numbers = range(max(start, 2), start + 10_000)
    primes = [n for n in numbers if all(n % d for d in range(2, int(n**0.5) + 1))]
    return str(len(primes)).encode()
```

Then send it to the cluster, once per input:

```python
import alloy

cluster = alloy.connect("cluster/master")
inputs = [str(start).encode() for start in range(0, 1_000_000, 10_000)]
results = cluster.map("primes.py", inputs, threads=1, ram_mb=100)
print(sum(int(result) for result in results), "primes below one million")
```

Results arrive in the same order as the inputs.

## Try it on one computer

You need Docker, Rust, Python 3.10 or newer, and [uv](https://docs.astral.sh/uv).

1. Build alloy, create the keys and start the server:

   ```bash
   cargo build --release
   ./target/release/alloy-setup localhost
   docker compose up -d
   uv venv && uv pip install ./crates/alloy-python
   ```

2. Open `cluster/worker/node-config.toml`. In `[engines.native]`, set `enabled`
   and `allow_install` to `true`. Adjust the limits if you like.

3. Start the worker and leave it running:

   ```bash
   ./target/release/alloy-worker cluster/worker/node-config.toml
   ```

4. In another terminal, run a demo:

   ```bash
   .venv/bin/python examples/life/demo.py --cluster
   .venv/bin/python examples/mandelbrot/demo.py
   ```

   The first one looks for the liveliest of 100 Game of Life worlds. The second
   draws a fractal, and installs numpy on the worker by itself.

## Add more computers

**On the main computer**, tell alloy the address that the others can reach, and
open the server to your network:

```bash
./target/release/alloy-setup 192.168.0.10
ALLOY_BIND=0.0.0.0 docker compose up -d --force-recreate
```

The keys stay the same. If the address changes later, run these again, and then
fix the `url` in the `cluster.toml` of each machine.

**On each of the others:**

1. Copy the folder `cluster/worker` there. It holds a key, so avoid email and chat.
2. Put the worker from the [latest release](https://github.com/SamuelTM/alloy/releases/latest)
   in that folder. On Linux, make it executable with `chmod +x`.
3. Install Python, and uv if you want jobs to bring their own packages.
4. Edit `node-config.toml`, then start the worker with that file, as above.

To update a machine later, stop the worker, replace the program and start it
again. Your settings and keys stay. Use the same version on every machine.

**To send jobs from another computer**, copy the folder `cluster/master` there, and
install the file `alloy-...whl` for its system from the same release:

```bash
uv pip install alloy-0.9.2-cp310-abi3-win_amd64.whl
```

Connections are encrypted. The key in `cluster/worker` can only run jobs, while
the one in `cluster/master` can send code to every machine. Keep that one to
yourself.

## Add a phone, or any browser

A browser can be a worker too, for jobs that are WebAssembly modules. Nothing is
installed: the device opens a page.

1. On the main computer, serve that page, next to the server:

   ```bash
   ./target/release/alloy-web
   ```

   It uses the certificate in `cluster/server`, and port 8443. The server takes
   browsers on port 4223, which `docker compose` opens along with the other one.

2. On the device, install the file `cluster/worker/ca.pem` as a certificate
   authority that it trusts. Android and iOS have this in their settings, and iOS
   also asks you to turn on full trust for it. Without it, the browser refuses the
   page and the server.

3. Open `https://192.168.0.10:8443`, with the address of the main computer. Paste
   the `key` from `cluster/worker/cluster.toml`, say what the device has and what
   it gives, and press Start.

The device works while the page is open. On a phone the page must be on the screen,
which it keeps on. On a computer with Chrome you can minimize the window: the page
keeps the computer awake, until you close the page or the lid. As on other machines,
each job has one thread, and stops when it needs more than its `ram_mb`. The page
shows the memory that the running jobs use.

A cluster from an older alloy needs these lines in `cluster/server/nats.conf`, with
the two paths that the `tls` block of that file has, and a restart of the server:

```
websocket {
  port: 4223
  tls {
    cert_file: "/etc/alloy/server.pem"
    key_file: "/etc/alloy/server-key.pem"
  }
}
```

This was tried in Chrome on a computer, and on one phone.

## Let a guest help

A guest is a browser that is not yours, like the one of a friend. It works for
the cluster with a key of its own, which you can take away.

1. On the main computer, create the guest:

   ```bash
   ./target/release/alloy-setup guest ana
   ```

   This prints the key of the guest, once, and adds the guest to
   `cluster/server/nats.conf`. Then make the server read that file again: restart
   it, or send it the signal HUP, like `docker compose kill -s HUP nats`.

2. The guest opens the page of the worker, and pastes that key as the worker key.

A guest only gets WebAssembly jobs. It sees the code and the input of the jobs it
gets, and nothing else: not the stores, and not what the other machines get.

**The master checks guests.** Another machine runs the job of a guest as well,
and the two outputs must be equal. Neither machine can tell which jobs these are.

- With two guests or more, each job of a guest also goes to another guest. If
  they disagree, a machine of yours runs the job and says who is right.
- A machine of yours runs a share of those jobs instead, 1 in 4 unless you say
  otherwise. With one guest, that share is all that is checked:

  ```python
  cluster = alloy.connect("cluster/master", check_guests=0.5)
  ```

A guest whose output differs from the one of your machine gets no more jobs from
any master, and your script stops with an error, because other results of that
guest may be wrong too. Then take its key away, which also closes its connection:

```bash
./target/release/alloy-setup revoke ana
```

What to know before you count on this:

- With one guest and `check_guests=0.25`, a wrong result is caught 1 time in 4.
  `check_guests=1` catches all of them, and then the guest saves you no work.
- Two guests that give the same wrong output are only caught by that share.
- A job that two guests run ends when both answer, so the slower one counts. The
  output of a machine of yours ends the job at once, and the guest is compared
  with it when it answers.
- With `resume`, the output of one guest alone is not kept for later batches.
- The outputs of a guest go up to 256 KB.
- A job gives the same output on every machine, unless it writes the bytes of a
  float that is not a number. Such a job would look like a guest that cheats.
- A name that was banned stays banned. Invite that person again with another name.
- Only the page of the worker takes the key of a guest, not `alloy-worker`.

## Keep it running

A worker that starts before the server waits for it, so the order does not matter.

**Linux.** Save this as `~/.config/systemd/user/alloy-worker.service`, with the
folder where you put the worker:

```ini
[Unit]
Description=alloy worker

[Service]
WorkingDirectory=%h/alloy
ExecStart=%h/alloy/alloy-worker node-config.toml
# Services do not get the PATH of your terminal, where uv usually is.
Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin
Restart=always

[Install]
WantedBy=default.target
```

Then start it, now and with the machine:

```bash
systemctl --user enable --now alloy-worker
sudo loginctl enable-linger $USER
```

Without the second command, it only runs while you are logged in.

**Windows.** This starts the worker when you log in:

```bat
schtasks /create /tn "alloy worker" /sc onlogon /tr "C:\alloy\alloy-worker.exe C:\alloy\node-config.toml"
```

**The server without Docker.** Get `nats-server` from
[its releases](https://github.com/nats-io/nats-server/releases). In
`cluster/server/nats.conf`, put the full path of `cluster/server` in place of
`/etc/alloy`, and a folder for its data in place of `/data`. Then run it, by hand
or from a service like the one above:

```bash
nats-server --config cluster/server/nats.conf
```

## See what the cluster is doing

On the main computer, next to the server, run:

```bash
./target/release/alloy-status
```

Then open `https://192.168.0.10:8444`, with the address of that computer. The page
shows the workers and what each one gives, the jobs that run, how the latest jobs
ended, and the banned guests. It uses the key in `cluster/master` and the
certificate in `cluster/server`, so a device needs `ca.pem` here too, as in
[Add a phone](#add-a-phone-or-any-browser).

Anyone in your network can open the page, and there is no password. It shows the
names of the workers and the errors of the jobs, but no keys, inputs or outputs, and
nothing in it changes the cluster. Do not open that port to the internet.

It learns everything from the messages of the cluster. So it knows nothing from
before it started, and does not show the jobs that wait for a worker. Run only one
at a time: with two, idle workers take up to 10 seconds to notice a new batch.

## Good to know

**Say what each job needs.** `threads`, `ram_mb` and `disk_mb` decide which
machines can take it. A job that goes over its memory is stopped, and so is one
that goes over its GPU memory. The rest is only reserved, so be honest about it.

WebAssembly jobs correct this by themselves. Once five jobs of a batch have ended and
used about the same memory, the others get what those used and a tenth more on the
machines that do not have all of `ram_mb` for each thread, so that more of them fit. A
job that needs more than that starts again with all of its `ram_mb`, and this does not
count as a try.

**Use a GPU.** A machine gives its GPU when its settings have a `[limits.gpu]`
section. Ask for one with `vram_mb=4000`, and alloy sends the job to a machine with
that much GPU memory free. Other jobs do not see NVIDIA and AMD cards.

The limit counts everything the job puts on the GPU, including the few hundred
megabytes that libraries like CUDA take for themselves. On a Mac, the GPU uses the
same memory as everything else, so the limit there is `ram_mb` plus `vram_mb`. Two
cases are not limited yet: on Linux, a GPU without memory of its own, and in a
Linux container, other processes that a job starts on an NVIDIA card. AMD and
Intel cards on Linux are supported but were never tried on a real machine.

**Use packages.** Pass `env="pyproject.toml"` from a uv project that has a
`uv.lock`. Each machine installs those exact versions once, away from its own Python.

**Write jobs in Rust.** A job can also be a WebAssembly module: pass the `.wasm`
file where the Python file would go. It runs in a sandbox, without files, network
or clock, so a machine can take it without Python and without trusting it. Such a
job has one thread, and stops the moment it needs more than `ram_mb`. If it
panics, you see where, but not the message.

[examples/primes](examples/primes) is a complete job. Build and run it with:

```bash
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown --manifest-path examples/primes/Cargo.toml
.venv/bin/python examples/primes/demo.py
```

[examples/fractal](examples/fractal) draws a picture, one tile per job, and says
how many tiles each machine drew. Build it the same way, then run its `demo.py`.

A machine refuses these jobs with `enabled = false` in `[engines.wasm]`.

**See which machine ran a job.** Keep what `map` returns, and after each result
its `worker` has the name of the machine:

```python
batch = cluster.map("primes.py", inputs)
for result in batch:
    print(batch.worker, result)
```

**Survive a crash.** With `resume=True`, finished results are kept for a week. Run
the same script again and it continues from where it stopped.

**Do not wait for a slow machine.** When a machine of yours has nothing to do, it
runs a job that another machine still has, starting with the oldest. The output
that comes first counts, and the other machine then stops that job. Once some jobs
of the batch have ended, only a job that has run one and a half times as long as
most of them is copied.

Your fastest machines do not have to wait that long. Set `priority = 1` in `[node]`
of their `node-config.toml`, and start their workers again. When no job waits for
them, they run the jobs that machines with `priority = 2` still have, starting with
the newest. Machines that do not set it have 2, and so do guests and browsers.

Jobs that must not run twice at the same time, like those that write to a shared
folder, need `copies=False`:

```python
batch = cluster.map("report.py", inputs, copies=False)
```

**When things go wrong.** A job that fails, runs out of time or loses its machine is
tried up to three times, on another machine if there is one. A machine that has no
memory left for a job gives it back, and so does a worker that you stop with Ctrl+C,
or a page with its Stop button. That does not count as a try. A job that uses more
memory than it declared fails at once, unless only a guest says so. If no machine can
take it, it waits, and alloy tells you why. When your script stops, its jobs stop too.
While the server cannot be reached, the jobs go on, and their results arrive once it
is back.

## Working on alloy

`./check.sh` runs every check. It needs Docker, uv, and the Rust target
`wasm32-unknown-unknown`. The checks of the worker in a browser also need Chrome,
and are skipped without it.

The page of that worker is in `web`. Its NATS client, `web/nats.js`, is built from
the versions in `web/package.json`, with `npm install && npm run build` there.

To publish a version, update the version numbers, commit, and push a tag such as
`v0.2.0`. GitHub builds the programs and adds them to the release.

## License

[MIT](LICENSE)
