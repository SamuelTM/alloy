import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import alloy
import pytest

ROOT = Path(__file__).parent.parent
WORKER = ROOT / "target/debug/alloy-worker"
SETUP = ROOT / "target/debug/alloy-setup"

# The tests have their own cluster, so that real workers do not take their jobs.
PORT = int(os.environ.get("ALLOY_TEST_PORT", 14222))
# Added to the port of a server, it gives the port for workers in a browser.
WEB_SOCKET = 100
FOLDER = Path(tempfile.mkdtemp(prefix="alloy-tests-")).resolve()
# Without it, NATS runs in Docker. Windows machines of GitHub have no Docker for it.
NATS = os.environ.get("ALLOY_TEST_NATS")
MASTER_ACCESS = FOLDER / "cluster/master"
WORKER_ACCESS = FOLDER / "cluster/worker"
# Keys of the guests of the cluster, by name. The second one gets banned.
GUESTS = {"guest": "", "cheater": "", "pair": ""}


def start_server(port: int) -> str | subprocess.Popen:
    """Starts NATS, in a container or with the program in ALLOY_TEST_NATS."""
    server = FOLDER / "cluster/server"
    if NATS:
        # The paths in the configuration are those of the container.
        data = tempfile.mkdtemp(prefix="alloy-nats-", dir=FOLDER)
        config = (server / "nats.conf").read_text()
        config = config.replace("/etc/alloy", server.as_posix())
        config = config.replace('"/data"', f'"{Path(data).as_posix()}"')
        config = config.replace("port: 4223", f"port: {port + WEB_SOCKET}")
        path = Path(data, "nats.conf")
        path.write_text(config)
        command = [NATS, "--config", path, "--addr", "127.0.0.1", "--port", str(port)]
        return subprocess.Popen(command, stderr=subprocess.DEVNULL)
    command = ["docker", "run", "--rm", "--detach"]
    command += ["--publish", f"127.0.0.1:{port}:4222"]
    command += ["--publish", f"127.0.0.1:{port + WEB_SOCKET}:4223"]
    command += ["--volume", f"{server}:/etc/alloy:ro"]
    command += ["nats:2", "--config", "/etc/alloy/nats.conf"]
    return subprocess.check_output(command, text=True).strip()


def stop_server(server: str | subprocess.Popen) -> None:
    if isinstance(server, subprocess.Popen):
        server.kill()
        server.wait()
    else:
        subprocess.run(["docker", "kill", server], stdout=subprocess.DEVNULL)


def use_port(access: Path, port: int) -> None:
    path = access / "cluster.toml"
    path.write_text(re.sub(r":\d+\"", f':{port}"', path.read_text()))


def connect_when_ready(access: Path) -> alloy.Cluster:
    for _ in range(50):
        try:
            return alloy.connect(access)
        except RuntimeError:
            time.sleep(0.2)
    return alloy.connect(access)


class Link:
    """Passes connections on to a port of the server, except while it is cut."""

    def __init__(self, target: int):
        self.target = target
        self.is_cut = False
        self.ends = []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self.listen, daemon=True).start()

    def listen(self) -> None:
        while True:
            client, _ = self.listener.accept()
            if self.is_cut:
                client.close()
                continue
            server = socket.create_connection(("127.0.0.1", self.target))
            self.ends += [client, server]
            for ends in (client, server), (server, client):
                threading.Thread(target=self.pass_on, args=ends, daemon=True).start()

    def pass_on(self, source: socket.socket, target: socket.socket) -> None:
        try:
            while data := source.recv(65536):
                target.sendall(data)
        except OSError:
            pass
        self.close(target)

    def close(self, end: socket.socket) -> None:
        try:
            end.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass  # The other side closed it first.

    def cut(self, seconds: float) -> None:
        """Nobody reaches the server for this long."""
        self.is_cut = True
        for end in self.ends:
            self.close(end)
        time.sleep(seconds)
        self.is_cut = False


@pytest.fixture(scope="session", autouse=True)
def server():
    subprocess.run([SETUP, "localhost"], cwd=FOLDER, check=True)
    for access in MASTER_ACCESS, WORKER_ACCESS:
        use_port(access, PORT)
    for name in GUESTS:
        command = [SETUP, "guest", name, FOLDER / "cluster/server"]
        said = subprocess.run(command, check=True, capture_output=True, text=True)
        GUESTS[name] = re.search(rf"{name}\.\w+", said.stdout).group()
    container = start_server(PORT)
    try:
        connect_when_ready(MASTER_ACCESS)
        yield
    finally:
        stop_server(container)
        shutil.rmtree(FOLDER, ignore_errors=True)


CONFIG = """
[node]
name = "{name}"
priority = {priority}

[limits.cpu]
max_threads = {threads}

[limits.ram]
max_mb = {ram_mb}

[limits.storage]
max_mb = 1000

[limits.gpu]
max_vram_mb = {vram_mb}

[engines.native]
enabled = {native}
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
        native=True,
        allow_install=False,
        priority=2,
        output=None,
        port=PORT,
    ) -> subprocess.Popen:
        name = f"worker-{len(processes)}"
        path = tmp_path / name / "node-config.toml"
        shutil.copytree(WORKER_ACCESS, path.parent)
        use_port(path.parent, port)
        path.write_text(
            CONFIG.format(
                name=name,
                priority=priority,
                threads=threads,
                ram_mb=ram_mb,
                vram_mb=vram_mb,
                python=python,
                native=str(native).lower(),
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


def build(example: str) -> Path:
    """Builds an example job that is written in Rust."""
    folder = ROOT / "examples" / example
    target = "wasm32-unknown-unknown"
    command = ["cargo", "build", "--quiet", "--release", "--target", target]
    subprocess.run(command, cwd=folder, check=True)
    return folder / "target" / target / f"release/{example}.wasm"


@pytest.fixture(scope="session")
def primes():
    return build("primes")


@pytest.fixture(scope="session")
def fractal():
    """A job that uses 3 bytes of memory for each pixel of its tile."""
    return build("fractal")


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
