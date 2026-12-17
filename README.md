# alloy

Runs Python jobs on a cluster of your own machines. Each job is a file that
defines `run(inputs: list[str]) -> bytes`: input file paths in, output bytes out.

> **Early stage.** Jobs run with no sandbox: they can read and change the files
> of the machines that run them. Use only machines that you own.

## Try it on one machine

Requires Docker, Rust, Python 3.10+ and [uv](https://docs.astral.sh/uv).

```bash
cargo build --release
./target/release/alloy-setup localhost
docker compose up -d
uv venv && uv pip install ./crates/alloy-python
```

`alloy-setup` created the folder `cluster`. Choose what this machine gives in
`cluster/worker/node-config.toml`, and set `enabled = true` and
`allow_install = true` there. Then start the worker:

```bash
./target/release/alloy-worker cluster/worker/node-config.toml
```

In another terminal, run a demo:

```bash
.venv/bin/python examples/life/demo.py --cluster
```

Without `--cluster`, it uses only the cores of this machine, for comparison.

## Use more machines

1. On the main machine, run `alloy-setup` with the name or IP address that the
   others use to reach it. If you already have a folder `cluster`, delete it
   first. All machines will need the new files.

   ```bash
   ./target/release/alloy-setup 192.168.0.10
   ```

2. Open the server to the network. Connections are encrypted and need a key.

   ```bash
   ALLOY_BIND=0.0.0.0 docker compose up -d --force-recreate
   ```

3. Copy the folder `cluster/worker` to each machine over a safe channel, edit its
   `node-config.toml`, and start `alloy-worker` there.

The machines that only run jobs do not need Rust. Download the worker from the
[latest release](https://github.com/SamuelTM/alloy/releases/latest). To update it,
stop the worker, replace the program and start it again. The other files stay.

```powershell
# Windows
curl.exe -fLo alloy-worker.exe https://github.com/SamuelTM/alloy/releases/latest/download/alloy-worker-windows-x86_64.exe
```

```bash
# Linux
curl -fLo alloy-worker https://github.com/SamuelTM/alloy/releases/latest/download/alloy-worker-linux-x86_64
chmod +x alloy-worker
```

On Linux, the worker can also run in a container, which keeps jobs away from the
files of the machine:

```bash
docker build -t alloy-worker .
docker run -d --name alloy-worker -v "$PWD/cluster/worker:/alloy" alloy-worker
```

Keep `cluster/master` on the main machine. Whoever has it can run code on every
worker. Workers share one key, which cannot send jobs.

## Write a job

```python
import alloy

cluster = alloy.connect("cluster/master")
for output in cluster.map("job.py", [b"first", b"second"], threads=1, ram_mb=512):
    print(output)
```

Each job declares what it needs, and only goes to machines with that much to
spare. A job that uses more memory than it declared is stopped. Threads and disk
are trusted: the worker reserves them, but does not measure them.

### Packages

Pass `env="pyproject.toml"` to use the packages of a [uv](https://docs.astral.sh/uv)
project. Machines with `allow_install = true` install the exact versions of its
`uv.lock` in an isolated environment, once, without touching their own Python.
Isolated means separate packages. It is not a sandbox.

```bash
.venv/bin/python examples/mandelbrot/demo.py
```

### Long batches

If your script may stop halfway, pass `resume=True` and run it again: jobs that
already finished return their saved output. Outputs are kept for a week. Use it
only when equal inputs give equally good outputs.

### When a machine cannot run a job

If a machine cannot run a job, the job goes to another one. If none can, the job
waits and alloy says why.

## Test

```bash
./check.sh
```

## Release

Change `version` in `crates/alloy-core/Cargo.toml`, commit, and push a tag with the
same number. GitHub builds the programs for Windows, Linux and macOS.

```bash
git tag v0.2.0 && git push origin main v0.2.0
```
