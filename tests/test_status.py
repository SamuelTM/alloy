import json
import ssl
import subprocess
import time
import urllib.request

import pytest

from conftest import FOLDER, MASTER_ACCESS, PORT, ROOT, WEB_SOCKET

STATUS = ROOT / "target/debug/alloy-status"
STATUS_PORT = PORT + 3 * WEB_SOCKET

ECHO = """
def run(inputs):
    return open(inputs[0], "rb").read()
"""

SLOW = """
import time

def run(inputs):
    data = open(inputs[0], "rb").read()
    assert data != b"bad", "no good"
    time.sleep(1.5)
    return data
"""


@pytest.fixture
def state():
    """Runs the status program, and returns what tells its state."""
    address = f"127.0.0.1:{STATUS_PORT}"
    command = [STATUS, MASTER_ACCESS, FOLDER / "cluster/server", address]
    program = subprocess.Popen(command, stderr=subprocess.PIPE, text=True)
    # It says where the page is once it listens.
    program.stderr.readline()
    context = ssl.create_default_context(cafile=MASTER_ACCESS / "ca.pem")
    url = f"https://localhost:{STATUS_PORT}/state"

    def wait(ready, seconds=15):
        """Waits until `ready` accepts the state, and returns it."""
        deadline = time.monotonic() + seconds
        while True:
            state = json.load(urllib.request.urlopen(url, context=context))
            if ready(state):
                return state
            assert time.monotonic() < deadline, f"timed out, got: {state}"
            time.sleep(0.1)

    yield wait
    program.kill()
    program.wait()


def test_shows_workers_and_jobs(cluster, module, start_worker, state):
    start_worker(threads=2)
    path = module(SLOW)
    batch = cluster.map(path, [b"good", b"good"], ram_mb=400, copies=False)
    running = state(lambda state: len(state["runs"]) == 2)
    assert [run["worker"] for run in running["runs"]] == ["worker-0"] * 2
    assert len({run["batch"] for run in running["runs"]}) == 1
    list(batch)
    with pytest.raises(RuntimeError, match="no good"):
        list(cluster.map(path, [b"bad"]))
    ended = state(lambda state: any(end["status"] == "failed" for end in state["ends"]))
    [worker] = ended["workers"]
    assert (worker["name"], worker["done"]) == ("worker-0", 2)
    assert worker["average"] >= 1.5
    assert "no good" in ended["ends"][0]["detail"]
    # Another test may have had this guest banned.
    assert set(ended["banned"]) <= {"cheater"}


def test_idle_workers_do_not_wait_for_it(cluster, module, start_worker, state):
    """NATS no longer tells workers that there is no master, so this program does."""
    start_worker()
    state(lambda state: any(worker["online"] for worker in state["workers"]))
    path = module(ECHO)
    for _ in range(3):
        time.sleep(1)
        start = time.monotonic()
        assert list(cluster.map(path, [b"x"])) == [b"x"]
        # Without an answer, a worker only asks again after 10 seconds.
        assert time.monotonic() - start < 4
