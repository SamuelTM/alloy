import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import alloy
import pytest

ROOT = Path(__file__).parent.parent
WORKER = ROOT / "target/debug/alloy-worker"
SETUP = ROOT / "target/debug/alloy-setup"

# The tests have their own cluster, so that real workers do not take their jobs.
PORT = 14222
FOLDER = Path(tempfile.mkdtemp(prefix="alloy-tests-")).resolve()
MASTER_ACCESS = FOLDER / "cluster/master"
WORKER_ACCESS = FOLDER / "cluster/worker"


@pytest.fixture(scope="session", autouse=True)
def server():
    subprocess.run([SETUP, "localhost"], cwd=FOLDER, check=True)
    for access in MASTER_ACCESS, WORKER_ACCESS:
        path = access / "cluster.toml"
        path.write_text(path.read_text().replace(":4222", f":{PORT}"))
    command = ["docker", "run", "--rm", "--detach"]
    command += ["--publish", f"127.0.0.1:{PORT}:4222"]
    command += ["--volume", f"{FOLDER}/cluster/server:/etc/alloy:ro"]
    command += ["nats:2", "--config", "/etc/alloy/nats.conf"]
    container = subprocess.check_output(command, text=True).strip()
    try:
        for _ in range(50):
            try:
                alloy.connect(MASTER_ACCESS)
                break
            except RuntimeError:
                time.sleep(0.2)
        yield
    finally:
        subprocess.run(["docker", "kill", container], stdout=subprocess.DEVNULL)
        shutil.rmtree(FOLDER)


CONFIG = """
[node]
name = "{name}"

[limits.cpu]
max_threads = {threads}

[limits.ram]
max_mb = {ram_mb}

[limits.storage]
max_mb = 1000

[limits.gpu]
max_vram_mb = {vram_mb}

[engines.native]
enabled = true
python = '{python}'
allow_install = {allow_install}
"""


@pytest.fixture
def start_worker(tmp_path):
    """Starts workers that are killed at the end of the test."""
    processes = []

    def start(
        threads=1,
        ram_mb=1000,
        vram_mb=0,
        python=sys.executable,
        allow_install=False,
        output=None,
    ) -> subprocess.Popen:
        name = f"worker-{len(processes)}"
        path = tmp_path / name / "node-config.toml"
        shutil.copytree(WORKER_ACCESS, path.parent)
        path.write_text(
            CONFIG.format(
                name=name,
                threads=threads,
                ram_mb=ram_mb,
                vram_mb=vram_mb,
                python=python,
                allow_install=str(allow_install).lower(),
            )
        )
        processes.append(subprocess.Popen([WORKER, path], stdout=output, stderr=output))
        return processes[-1]

    yield start
    for process in processes:
        process.kill()
        process.wait()


@pytest.fixture
def cluster():
    return alloy.connect(MASTER_ACCESS)


@pytest.fixture
def module(tmp_path):
    """Writes the source of a job module to a file."""

    def write(source: str) -> Path:
        path = tmp_path / "module.py"
        path.write_text(source)
        return path

    return write


@pytest.fixture
def wait_for_error(capfd):
    """Waits for a text in the error output, and returns all of the output."""

    def wait(text: str, seconds: float = 30) -> str:
        errors = ""
        deadline = time.monotonic() + seconds
        while text not in errors:
            assert time.monotonic() < deadline, f"timed out, got: {errors}"
            time.sleep(0.05)
            errors += capfd.readouterr().err
        return errors

    return wait
