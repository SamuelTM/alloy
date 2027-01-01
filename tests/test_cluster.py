"""Needs Docker and the worker built. See the README."""

import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import alloy
import pytest

from conftest import (
    MASTER_ACCESS,
    PORT,
    WORKER,
    Link,
    connect_when_ready,
    start_server,
    stop_server,
    use_port,
)

ECHO = """
def run(inputs):
    return open(inputs[0], "rb").read()
"""

# Jobs run below the folder of their worker, which has its name.
WORKER_NAME = "__import__('pathlib').Path.cwd().parents[2].name"

ECHO_WITH_WORKER = f"""
import time

def run(inputs):
    data = open(inputs[0], "rb").read()
    if data == b"slow":
        time.sleep(1)
    return data + b" " + {WORKER_NAME}.encode()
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
    if os.name == "nt":
        # There, `os.kill` would end the process.
        command = ["tasklist", "/fi", f"PID eq {pid}", "/fo", "csv", "/nh"]
        return f'"{pid}"' in subprocess.run(command, capture_output=True, text=True).stdout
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


def test_payloads_of_any_size(start_worker, cluster, module):
    start_worker()
    # Up to 256 KB they travel inside the messages, which are limited to 1 MB.
    sizes = [0, 1, 256 * 1024, 256 * 1024 + 1, 5_000_000]
    inputs = [bytes(range(256)) * (size // 256) + b"x" * (size % 256) for size in sizes]
    assert list(cluster.map(module(ECHO), inputs)) == inputs


def test_no_inputs(cluster, module):
    assert list(cluster.map(module(ECHO), [])) == []


def test_failure_raises_and_the_batch_goes_on(start_worker, cluster, module):
    start_worker()
    batch = cluster.map(module(FAIL_ON_BAD), [b"bad", b"good"])
    with pytest.raises(RuntimeError, match="on purpose"):
        next(batch)
    assert next(batch) == b"good"


def test_job_that_fails_on_one_node_runs_on_another(start_worker, cluster, module):
    start_worker(), start_worker()
    time.sleep(1)
    # Each worker runs its jobs below its own folder.
    source = """
import os, time
def run(inputs):
    assert "worker-0" not in os.getcwd(), "broken node"
    time.sleep(0.3)
    return b"ok"
"""
    assert list(cluster.map(module(source), [b""] * 8)) == [b"ok"] * 8


def test_job_that_is_too_long_for_every_node_fails_after_three_tries(
    start_worker, cluster, module
):
    start_worker()
    source = "def run(inputs):\n    while True: pass\n"
    with pytest.raises(RuntimeError, match="job 0 failed 3 times, last error: Timeout"):
        next(cluster.map(module(source), [b""], timeout_s=0.5))


# Writes its process id where the test can see it, then never ends on the first worker.
STUCK_ON_FIRST_WORKER = f"""
import os, time
from pathlib import Path

def run(inputs):
    if {WORKER_NAME} == "worker-0":
        Path(open(inputs[0]).read()).write_text(str(os.getpid()))
        time.sleep(600)
    return {WORKER_NAME}.encode()
"""


def test_job_that_runs_out_of_time_on_a_node_runs_on_another(
    start_worker, cluster, module, tmp_path
):
    start_worker()
    pid_file = tmp_path / "pid"
    job = module(STUCK_ON_FIRST_WORKER)
    batch = cluster.map(job, [str(pid_file).encode()], timeout_s=3, copies=False)
    wait_until(pid_file.exists)
    start_worker()
    assert next(batch) == b"worker-1"


def test_idle_node_runs_a_job_that_another_node_is_slow_with(
    start_worker, cluster, module, tmp_path
):
    start_worker()
    pid_file = tmp_path / "pid"
    batch = cluster.map(module(STUCK_ON_FIRST_WORKER), [str(pid_file).encode()], lease_s=1)
    wait_until(pid_file.exists)
    start_worker()
    assert next(batch) == b"worker-1"
    assert batch.worker == "worker-1"
    # The slow node hears that nobody waits for its run, and stops it.
    pid = int(pid_file.read_text())
    wait_until(lambda: not is_running(pid))


def test_slow_node_stops_even_if_the_script_ends_with_the_last_result(
    start_worker, module, tmp_path
):
    start_worker()
    pid_file = tmp_path / "pid"
    path = module(STUCK_ON_FIRST_WORKER)
    script = f"""
import alloy
print(*alloy.connect({str(MASTER_ACCESS)!r}).map({str(path)!r}, [{str(pid_file).encode()!r}]))
"""
    master = subprocess.Popen([sys.executable, "-c", script])
    wait_until(lambda: pid_file.exists() and pid_file.read_text())
    start_worker()
    assert master.wait(timeout=15) == 0
    # Without the message of the master, it would go on for 30 seconds.
    wait_until(lambda: not is_running(int(pid_file.read_text())), seconds=4)


def test_node_of_the_first_priority_does_not_wait_to_copy_a_job(
    start_worker, cluster, module
):
    source = f"""
import time

def run(inputs):
    data = open(inputs[0], "rb").read()
    # The second job is only slow on the first worker.
    if data == b"first":
        time.sleep(4)
    elif {WORKER_NAME} == "worker-0":
        time.sleep(60)
    return data
"""
    start_worker()
    batch = cluster.map(module(source), [b"first", b"second"])
    assert next(batch) == b"first"
    start = time.monotonic()
    start_worker(priority=1)
    assert next(batch) == b"second"
    assert batch.worker == "worker-1"
    # Another node would wait until the job had run for 6 seconds.
    assert time.monotonic() - start < 5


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


@pytest.mark.skipif(os.name == "nt", reason="a test cannot send Ctrl+C there")
def test_worker_that_is_told_to_stop_gives_its_jobs_back(start_worker, cluster, module, tmp_path):
    log = tmp_path / "log"
    source = f"""
import time

def run(inputs):
    with open({str(log)!r}, "a") as log:
        log.write("x")
    time.sleep(float(open(inputs[0]).read()))
"""
    start = time.monotonic()
    batch = cluster.map(module(source), [b"600"], copies=False)
    # More times than a job may lose its worker.
    for count in range(1, 5):
        worker = start_worker()
        wait_until(lambda: log.exists() and len(log.read_text()) == count)
        worker.terminate()
        assert worker.wait(timeout=10) == 0
    # A lease takes longer than all of this.
    assert time.monotonic() - start < 30
    del batch


def test_jobs_go_on_while_the_server_is_away(start_worker, module, tmp_path):
    link = Link(PORT)
    access = Path(shutil.copytree(MASTER_ACCESS, tmp_path / "master"))
    use_port(access, link.port)
    start_worker(threads=2, port=link.port)
    log = tmp_path / "log"
    source = f"""
import time

def run(inputs):
    data = open(inputs[0]).read()
    with open({str(log)!r}, "a") as log:
        print(data, file=log)
    time.sleep(float(data))
    return data.encode()
"""
    # One job ends while nobody can hear of it, and the other one later.
    seconds = [b"3", b"10"]
    batch = alloy.connect(access).map(module(source), seconds, lease_s=2, ram_mb=100)
    wait_until(lambda: log.exists() and len(log.read_text().split()) == 2)
    link.cut(seconds=6)
    assert list(batch) == seconds
    assert len(log.read_text().split()) == 2


# Writes its process id, and leaves a mark if it runs until the end.
MARK_WHEN_DONE = """
import os, time
from pathlib import Path

def run(inputs):
    folder = Path(open(inputs[0]).read())
    (folder / "pid").write_text(str(os.getpid()))
    time.sleep(6)
    (folder / "done").touch()
    return b""
"""


def test_jobs_stop_when_the_script_is_killed(start_worker, module, tmp_path):
    start_worker()
    path = module(MARK_WHEN_DONE)
    script = f"""
import alloy
batch = alloy.connect({str(MASTER_ACCESS)!r}).map({str(path)!r}, [{str(tmp_path).encode()!r}], lease_s=1)
next(batch)
"""
    master = subprocess.Popen([sys.executable, "-c", script])
    pid_file = tmp_path / "pid"
    wait_until(lambda: pid_file.exists() and pid_file.read_text())
    master.kill()
    master.wait()

    job = int(pid_file.read_text())
    wait_until(lambda: not is_running(job), seconds=4)
    assert not (tmp_path / "done").exists()


def test_jobs_stop_at_once_when_the_script_is_interrupted(start_worker, module, tmp_path):
    start_worker()
    path = module(MARK_WHEN_DONE)
    pid_file = tmp_path / "pid"
    script = f"""
import alloy, pathlib, time
batch = alloy.connect({str(MASTER_ACCESS)!r}).map({str(path)!r}, [{str(tmp_path).encode()!r}])
pid_file = pathlib.Path({str(pid_file)!r})
while not (pid_file.exists() and pid_file.read_text()):
    time.sleep(0.05)
raise KeyboardInterrupt
"""
    subprocess.run([sys.executable, "-c", script], stderr=subprocess.DEVNULL, timeout=15)
    wait_until(lambda: not is_running(int(pid_file.read_text())), seconds=4)
    assert not (tmp_path / "done").exists()


def test_jobs_stop_when_nobody_reads_the_batch(start_worker, cluster, module, tmp_path):
    start_worker()
    batch = cluster.map(module(MARK_WHEN_DONE), [str(tmp_path).encode()], lease_s=1)
    pid_file = tmp_path / "pid"
    wait_until(lambda: pid_file.exists() and pid_file.read_text())
    del batch

    job = int(pid_file.read_text())
    wait_until(lambda: not is_running(job), seconds=4)
    assert not (tmp_path / "done").exists()


def test_long_job_keeps_its_lease(start_worker, cluster, module):
    start_worker(), start_worker()
    source = "import time, os\ndef run(inputs):\n    time.sleep(4)\n    return b'done'\n"
    start = time.monotonic()
    assert list(cluster.map(module(source), [b""], lease_s=1)) == [b"done"]
    assert time.monotonic() - start < 7


def test_two_scripts_share_the_workers(start_worker, cluster, module):
    start_worker(threads=2)
    path = module(ECHO)
    idle = alloy.connect(MASTER_ACCESS)
    outputs = {}

    def send(name: str) -> None:
        inputs = [f"{name} {i}".encode() for i in range(30)]
        other = alloy.connect(MASTER_ACCESS)
        outputs[name] = list(other.map(path, inputs)) == inputs

    start = time.monotonic()
    scripts = [threading.Thread(target=send, args=(name,)) for name in "ab"]
    for script in scripts:
        script.start()
    for script in scripts:
        script.join()
    assert outputs == {"a": True, "b": True}
    # Requests for work do not go to the masters that have no jobs.
    assert time.monotonic() - start < 6
    del idle


def test_one_worker_runs_jobs_at_the_same_time_up_to_its_limits(
    start_worker, cluster, module
):
    start_worker(threads=3, ram_mb=1000)
    source = """
import time
def run(inputs):
    start = time.time()
    time.sleep(1)
    return f"{start} {time.time()}".encode()
"""

    def most_at_once(**resources) -> int:
        outputs = cluster.map(module(source), [b""] * 4, **resources)
        spans = [tuple(map(float, output.split())) for output in outputs]
        return max(sum(a <= start < b for a, b in spans) for start, _ in spans)

    assert most_at_once(ram_mb=100) == 3
    assert most_at_once(threads=2, ram_mb=100) == 1
    assert most_at_once(ram_mb=500) == 2


def test_job_goes_to_the_node_where_it_fits(start_worker, cluster, module):
    start_worker(ram_mb=200)
    start_worker(ram_mb=1000)
    source = f"def run(inputs): return {WORKER_NAME}.encode()\n"
    outputs = cluster.map(module(source), [b""] * 5, ram_mb=600)
    assert set(outputs) == {b"worker-1"}


def test_only_jobs_that_ask_for_the_gpu_see_it(
    start_worker, cluster, module, monkeypatch
):
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    start_worker()
    start_worker(vram_mb=8000)
    source = f"""
import os
def run(inputs):
    return f"{{{WORKER_NAME}}} {{os.environ['CUDA_VISIBLE_DEVICES']}}".encode()
"""
    outputs = set(cluster.map(module(source), [b""] * 5, vram_mb=4000))
    assert outputs == {b"worker-1 0"}

    outputs = cluster.map(module(source), [b""] * 5)
    assert {output.split()[1] for output in outputs} == {b"-1"}


def test_job_cannot_use_more_memory_than_declared(start_worker, cluster, module):
    start_worker()
    # The memory belongs to a child process, which counts too.
    source = """
import subprocess, sys
def run(inputs):
    code = "import time; data = b'x' * 400_000_000; time.sleep(60)"
    subprocess.run([sys.executable, "-c", code])
    return b""
"""
    with pytest.raises(RuntimeError, match="declared 200 MB"):
        next(cluster.map(module(source), [b""], ram_mb=200))


def test_worker_waits_for_a_server_that_is_not_there_yet(
    start_worker, module, tmp_path
):
    worker = start_worker()
    worker.kill()
    config = Path(worker.args[1])
    use_port(config.parent, PORT + 1)
    log = tmp_path / "log"
    with open(log, "w") as output:
        worker = subprocess.Popen([WORKER, config], stderr=output)
    try:
        wait_until(lambda: "keeps trying" in log.read_text())
        assert worker.poll() is None

        access = Path(shutil.copytree(MASTER_ACCESS, tmp_path / "master"))
        use_port(access, PORT + 1)
        container = start_server(PORT + 1)
        try:
            cluster = connect_when_ready(access)
            assert list(cluster.map(module(ECHO), [b"a"])) == [b"a"]
        finally:
            stop_server(container)
    finally:
        worker.kill()
        worker.wait()


def test_processes_started_by_a_job_die_with_it(start_worker, cluster, module, tmp_path):
    start_worker()
    pid_file = tmp_path / "pid"
    source = f"""
import subprocess, sys, time
def run(inputs):
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
    open({str(pid_file)!r}, "w").write(str(child.pid))
    time.sleep(600)
"""
    with pytest.raises(RuntimeError, match="Timeout"):
        next(cluster.map(module(source), [b""], timeout_s=2))
    wait_until(lambda: not is_running(int(pid_file.read_text())), seconds=3)


def test_two_workers_cannot_share_a_folder(start_worker):
    first = start_worker()
    config = first.args[1]
    wait_until((config.parent / "alloy-data/jobs").exists)
    second = subprocess.run([first.args[0], config], capture_output=True, text=True)
    assert "another worker is using" in second.stderr


def test_batch_says_which_node_ran_each_job(start_worker, cluster, module):
    start_worker()
    batch = cluster.map(module(ECHO), [b"a"])
    assert batch.worker is None
    assert next(batch) == b"a"
    assert batch.worker == "worker-0"


def test_refused_jobs_wait_for_a_node_that_can_run_them(
    start_worker, cluster, module, wait_for_error
):
    start_worker(python="/missing/python")
    batch = cluster.map(module(ECHO), [b"a", b"b"])

    errors = wait_for_error("NO_ELIGIBLE_WORKER")
    assert "2 jobs waiting" in errors
    assert "could not start /missing/python" in errors

    start_worker()
    assert list(batch) == [b"a", b"b"]


def test_resume_continues_after_the_script_is_killed(
    start_worker, cluster, module, tmp_path
):
    start_worker()
    log = tmp_path / "log"
    path = module(
        f"""
def run(inputs):
    data = open(inputs[0]).read()
    with open({str(log)!r}, "a") as log:
        print(data, file=log)
    return data.encode()
"""
    )
    # The path makes these jobs different from those of earlier test runs.
    inputs = [f"{tmp_path} {i}".encode() for i in range(6)]
    script = f"""
import os, alloy
batch = alloy.connect({str(MASTER_ACCESS)!r}).map({str(path)!r}, {inputs!r}, resume=True)
next(batch), next(batch)
os.kill(os.getpid(), 9)
"""
    # Windows gives the number back as it is.
    assert subprocess.run([sys.executable, "-c", script]).returncode in (-9, 9)

    assert list(cluster.map(path, inputs, resume=True)) == inputs
    runs = log.read_text().splitlines()
    assert runs.count(inputs[0].decode()) == 1
    assert runs.count(inputs[1].decode()) == 1

    # Everything is saved now, and without resume everything runs again.
    total = len(runs)
    assert list(cluster.map(path, inputs, resume=True)) == inputs
    assert len(log.read_text().splitlines()) == total
    assert list(cluster.map(path, inputs)) == inputs
    assert len(log.read_text().splitlines()) == total + 6


def test_paused_terminal_does_not_stop_the_worker(start_worker, cluster, module):
    # A paused terminal takes nothing, so whoever writes to it waits. Selecting
    # text in a Windows console pauses it. A full pipe that nobody reads makes a
    # program wait in the same way, on every system.
    reader, writer = os.pipe()
    written = []

    def fill():
        try:
            while True:
                written.append(os.write(writer, bytes(1024)))
        except OSError:
            pass

    filling = threading.Thread(target=fill, daemon=True)
    filling.start()
    # It is full when no more goes in.
    count = -1
    while count != len(written):
        count = len(written)
        time.sleep(0.2)

    start_worker(threads=4, output=writer)
    inputs = [b"%d" % i for i in range(40)]
    assert list(cluster.map(module(ECHO), inputs, ram_mb=100)) == inputs
    # Without a reader, the write that waits fails, and its thread ends.
    os.close(reader)
    filling.join()
    os.close(writer)
