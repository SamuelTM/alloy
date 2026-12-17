import subprocess
import sys
from pathlib import Path

import alloy
import pytest

WORKER = Path(__file__).parent.parent / "target/debug/alloy-worker"


CONFIG = """
[node]
name = "{name}"
nats_url = "nats://127.0.0.1:4222"

[limits.cpu]
max_threads = {threads}

[limits.ram]
max_mb = {ram_mb}

[limits.storage]
max_mb = 1000

[engines.native]
enabled = true
python = '{python}'
"""


@pytest.fixture
def start_worker(tmp_path):
    """Starts workers that are killed at the end of the test."""
    processes = []

    def start(threads=1, ram_mb=1000, python=sys.executable) -> subprocess.Popen:
        name = f"worker-{len(processes)}"
        path = tmp_path / name / "node-config.toml"
        path.parent.mkdir()
        path.write_text(
            CONFIG.format(name=name, threads=threads, ram_mb=ram_mb, python=python)
        )
        processes.append(subprocess.Popen([WORKER, path]))
        return processes[-1]

    yield start
    for process in processes:
        process.kill()
        process.wait()


@pytest.fixture
def cluster():
    return alloy.connect()


@pytest.fixture
def module(tmp_path):
    """Writes the source of a job module to a file."""

    def write(source: str) -> Path:
        path = tmp_path / "module.py"
        path.write_text(source)
        return path

    return write
