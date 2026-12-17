import subprocess
import sys
from pathlib import Path

import alloy
import pytest

WORKER = Path(__file__).parent.parent / "target/debug/alloy-worker"


@pytest.fixture
def start_worker():
    """Starts workers that are killed at the end of the test."""
    processes = []

    def start() -> subprocess.Popen:
        command = [WORKER, "nats://127.0.0.1:4222", sys.executable]
        processes.append(subprocess.Popen(command))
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
