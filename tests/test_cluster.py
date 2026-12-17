"""Needs NATS running and the worker built. See the README."""

import os
import time

import pytest

ECHO = """
def run(inputs):
    return open(inputs[0], "rb").read()
"""

ECHO_WITH_WORKER = """
import os, time

def run(inputs):
    data = open(inputs[0], "rb").read()
    if data == b"slow":
        time.sleep(1)
    return data + b" " + str(os.getppid()).encode()
"""

FAIL_ON_BAD = """
def run(inputs):
    data = open(inputs[0], "rb").read()
    assert data != b"bad", "on purpose"
    return data
"""

# Writes its process id where the test can see it, then hangs on the first run.
HANG_ONCE = """
import os, time
from pathlib import Path

def run(inputs):
    pid_file = Path(open(inputs[0]).read())
    if not pid_file.exists():
        pid_file.write_text(str(os.getpid()))
        time.sleep(600)
    return b"recovered"
"""


def is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


def wait_until(condition, seconds: float = 15) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def test_outputs_keep_the_order_and_jobs_are_shared(start_worker, cluster, module):
    start_worker(), start_worker()
    names = [b"slow", b"a", b"b", b"c"]
    outputs = [out.split() for out in cluster.map(module(ECHO_WITH_WORKER), names)]
    assert [name for name, _ in outputs] == names
    assert len({worker for _, worker in outputs}) == 2


def test_payload_above_the_message_limit(start_worker, cluster, module):
    start_worker()
    big = b"x" * 5_000_000
    assert list(cluster.map(module(ECHO), [big])) == [big]


def test_no_inputs(cluster, module):
    assert list(cluster.map(module(ECHO), [])) == []


def test_failure_raises_and_the_batch_goes_on(start_worker, cluster, module):
    start_worker()
    batch = cluster.map(module(FAIL_ON_BAD), [b"bad", b"good"])
    with pytest.raises(RuntimeError, match="on purpose"):
        next(batch)
    assert next(batch) == b"good"


def test_timeout(start_worker, cluster, module):
    start_worker()
    source = "def run(inputs):\n    while True: pass\n"
    with pytest.raises(RuntimeError, match="Timeout"):
        next(cluster.map(module(source), [b""], timeout_s=0.5))


def test_job_survives_the_death_of_its_worker(start_worker, cluster, module, tmp_path):
    first = start_worker()
    pid_file = tmp_path / "pid"
    batch = cluster.map(module(HANG_ONCE), [str(pid_file).encode()], lease_s=2)
    wait_until(lambda: pid_file.exists() and pid_file.read_text())

    first.kill()
    job = int(pid_file.read_text())
    wait_until(lambda: not is_running(job))

    start_worker()
    assert list(batch) == [b"recovered"]


def test_long_job_keeps_its_lease(start_worker, cluster, module):
    start_worker(), start_worker()
    source = "import time, os\ndef run(inputs):\n    time.sleep(4)\n    return b'done'\n"
    start = time.monotonic()
    assert list(cluster.map(module(source), [b""], lease_s=1)) == [b"done"]
    assert time.monotonic() - start < 7
