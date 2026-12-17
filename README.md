# alloy

Runs Python jobs on a cluster of your own machines. Each job is a file that
defines `run(inputs: list[str]) -> bytes`: input file paths in, output bytes out.

> **Early stage.** Workers run one job at a time with no sandbox and no
> authentication. NATS listens on localhost only. Do not expose it to a network.

## Try it

Requires Docker, Rust, uv and Python 3.10+.

```bash
docker compose up -d
cargo build --release
uv venv && uv pip install ./crates/alloy-python
```

Start one or more workers, each in its own terminal:

```bash
./target/release/alloy-worker
```

Run the Game of Life demo on them:

```bash
.venv/bin/python examples/life/demo.py --cluster
```

Without `--cluster`, the demo uses only the cores of this machine.

## Test

```bash
cargo build && .venv/bin/python tests/test_end_to_end.py
python3 examples/life/test_life.py
```
