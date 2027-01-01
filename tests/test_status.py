import json
import os
import socket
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

# The input is the path of a file. The job runs until that file exists.
WAIT_FOR_FILE = """
import os, time

def run(inputs):
    path = open(inputs[0], "rb").read()
    assert path != b"bad", "no good"
    while not os.path.exists(path.decode()):
        time.sleep(0.05)
    return path
"""


@pytest.fixture
def state(request):
    """Runs the status program, and returns what tells its state."""
    address = f"127.0.0.1:{STATUS_PORT}"
    # A test may start the program with another one.
    command = [*getattr(request, "param", []), STATUS]
    command += [MASTER_ACCESS, FOLDER / "cluster/server", address]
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


def test_shows_workers_and_jobs(cluster, module, start_worker, state, tmp_path):
    start_worker(threads=2, priority=1)
    path = module(WAIT_FOR_FILE)
    end = tmp_path / "end"
    batch = cluster.map(path, [str(end).encode()] * 2, ram_mb=400, copies=False)
    running = state(lambda state: len(state["runs"]) == 2)
    assert [run["worker"] for run in running["runs"]] == ["worker-0"] * 2
    assert len({run["batch"] for run in running["runs"]}) == 1
    end.touch()
    list(batch)
    with pytest.raises(RuntimeError, match="no good"):
        list(cluster.map(path, [b"bad"]))
    ended = state(lambda state: any(end["status"] == "failed" for end in state["ends"]))
    [worker] = ended["workers"]
    assert (worker["name"], worker["done"]) == ("worker-0", 2)
    assert worker["priority"] == 1
    assert worker["average"] > 0
    assert "no good" in ended["ends"][0]["detail"]
    # Another test may have had this guest banned.
    assert set(ended["banned"]) <= {"cheater"}


def test_idle_workers_do_not_wait_for_it(cluster, module, start_worker, state):
    """NATS no longer tells workers that there is no master, so this program does."""
    start_worker()
    state(lambda state: any(worker["online"] for worker in state["workers"]))
    path = module(ECHO)
    # The worker asks twice a second. Some of these batches start just after it asked.
    for pause in (0.6, 0.7, 0.9, 1, 0.65, 0.95):
        time.sleep(pause)
        start = time.monotonic()
        assert list(cluster.map(path, [b"x"])) == [b"x"]
        # Without an answer, a worker only asks again after 10 seconds.
        assert time.monotonic() - start < 4


@pytest.mark.skipif(os.name == "nt", reason="Windows has no such limit")
@pytest.mark.parametrize("state", [["sh", "-c", 'ulimit -n 64; exec "$@"', "sh"]], indirect=True)
def test_page_is_back_after_more_connections_than_it_can_have(state):
    connections = [socket.create_connection(("127.0.0.1", STATUS_PORT)) for _ in range(80)]
    time.sleep(2)
    for connection in connections:
        connection.close()
    assert state(lambda state: state["connected"])
