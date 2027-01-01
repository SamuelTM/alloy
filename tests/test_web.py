"""Needs what test_wasm.py needs, the page server built, and Chrome.

Without Chrome or the package playwright, these tests are skipped.
"""

import re
import shutil
import subprocess
import threading
import time
from pathlib import Path

import alloy
import pytest

from conftest import (
    FOLDER,
    GUESTS,
    MASTER_ACCESS,
    PORT,
    ROOT,
    WEB_SOCKET,
    WORKER_ACCESS,
    Link,
    use_port,
)
from test_status import state

playwright = pytest.importorskip("playwright.sync_api")

WEB = ROOT / "target/debug/alloy-web"
PAGE_PORT = PORT + 2 * WEB_SOCKET


@pytest.fixture(scope="module")
def browser():
    with playwright.sync_playwright() as context:
        try:
            # Chrome does not know the certificate authority of the tests.
            arguments = ["--ignore-certificate-errors"]
            browser = context.chromium.launch(channel="chrome", args=arguments)
        except playwright.Error:
            pytest.skip("needs Chrome")
        yield browser
        browser.close()


@pytest.fixture(scope="module")
def page_server():
    address = f"127.0.0.1:{PAGE_PORT}"
    command = [WEB, FOLDER / "cluster/server", address]
    server = subprocess.Popen(command, stderr=subprocess.PIPE, text=True)
    # It says where the page is once it listens.
    server.stderr.readline()
    yield f"https://localhost:{PAGE_PORT}/"
    server.kill()
    server.wait()


@pytest.fixture
def page(browser, page_server):
    """The page of the worker. It is closed at the end of the test."""
    # Also for what a test asks the server for by itself.
    page = browser.new_page(ignore_https_errors=True)
    page.goto(page_server)
    yield page
    page.close()


def wait_for(page, action):
    """Calls `action`, which waits for jobs, and returns what it returns.

    The call is in another thread, so that this one keeps answering the program
    that drives Chrome. When nothing answers it, on Windows, Chrome no longer
    starts the threads of the jobs, and the jobs never end.
    """
    outcome = {}

    def call():
        try:
            outcome["value"] = action()
        except Exception as error:
            outcome["error"] = error

    thread = threading.Thread(target=call, daemon=True)
    thread.start()
    while thread.is_alive():
        page.wait_for_timeout(50)
    if "error" in outcome:
        raise outcome["error"]
    return outcome["value"]


def wait_until(ready, seconds=10):
    deadline = time.monotonic() + seconds
    while not ready():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


@pytest.fixture
def start_browser_worker(page):
    def start(threads=1, ram_mb=1000, guest=None, page=page, port=PORT + WEB_SOCKET):
        key = re.search('key = "(.*)"', (WORKER_ACCESS / "cluster.toml").read_text())
        page.fill("#server", f"wss://localhost:{port}")
        page.fill("#key", GUESTS[guest] if guest else key.group(1))
        page.fill("#device-ram", "8000")
        page.fill("#ram", str(ram_mb))
        page.fill("#device-threads", "8")
        page.fill("#threads", str(threads))
        page.click("#start")
        state = page.locator("#state")
        playwright.expect(state).to_have_text("browser takes jobs from the cluster")
        return page

    return start


def test_browser_runs_rust_jobs(start_browser_worker, cluster, primes):
    page = start_browser_worker(threads=2)
    counts = cluster.map(primes, [b"0 500", b"500 1000"], ram_mb=16)
    assert wait_for(page, lambda: [int(count) for count in counts]) == [95, 73]
    playwright.expect(page.locator("#finished")).to_have_text("2 done, 0 failed")
    # Chrome shares the memory of a job, which the page then measures at any time.
    assert "share" not in page.locator("#log").inner_text()


def test_page_calls_itself_while_it_works(page, start_browser_worker):
    # Chrome keeps a page with a call running, and the computer awake.
    page.evaluate(
        """() => {
            window.ends = [];
            window.RTCPeerConnection = class extends RTCPeerConnection {
                constructor() {
                    super();
                    ends.push(this);
                }
            };
        }"""
    )
    start_browser_worker()
    states = "ends.map((end) => end.connectionState).join()"
    page.wait_for_function(f"{states} === 'connected,connected'")
    page.click("#start")
    page.wait_for_function(f"{states} === 'closed,closed'")


def test_browser_says_how_a_job_failed(start_browser_worker, cluster, primes):
    page = start_browser_worker()
    batch = cluster.map(primes, [b"no numbers", b"0 10"], ram_mb=16)
    with pytest.raises(RuntimeError, match="(?s)Exception.*unreachable.*memory in use"):
        wait_for(page, lambda: next(batch))
    assert wait_for(page, lambda: next(batch)) == b"4"
    # A module in Rust starts with 1 MB of memory or more.
    small = cluster.map(primes, [b"0 10"], ram_mb=0)
    with pytest.raises(RuntimeError, match="ResourceLimitExceeded"):
        wait_for(page, lambda: next(small))


def test_browser_stops_a_job_at_its_timeout(start_browser_worker, cluster, primes):
    page = start_browser_worker()
    endless = cluster.map(primes, [b"0 4000000000"], ram_mb=16, timeout_s=1)
    with pytest.raises(RuntimeError, match="Timeout"):
        wait_for(page, lambda: next(endless))
    # Longer than the timers of a browser.
    quick = cluster.map(primes, [b"0 10"], ram_mb=16, timeout_s=3_000_000)
    assert wait_for(page, lambda: next(quick)) == b"4"


def test_page_that_is_told_to_stop_gives_its_jobs_back(start_browser_worker, cluster, primes):
    batch = cluster.map(primes, [b"0 4000000000"], ram_mb=16, copies=False)
    start = time.monotonic()
    # More times than a job may lose its worker.
    for _ in range(4):
        page = start_browser_worker()
        playwright.expect(page.locator("#jobs")).to_have_text("1")
        page.click("#start")
        playwright.expect(page.locator("#log")).to_contain_text("rejected: the page was told to stop")
        page.reload()
    # A lease takes longer than all of this.
    assert time.monotonic() - start < 30
    del batch


# Gives one job like a master of another version, and returns what the worker answers.
OTHER_MASTER = """async ([servers, key, engine]) => {
    const { nkeyAuthenticator, wsconnect } = await import("./nats.js");
    const authenticator = nkeyAuthenticator(new TextEncoder().encode(key));
    const client = await wsconnect({ servers, authenticator });
    const results = client.subscribe("alloy.results", { max: 1 });
    client.subscribe("alloy.work", {
        max: 1,
        callback: (_, message) => message.respond(JSON.stringify({
            protocol: 1, job_id: "old", attempt: 1, engine, module: "old/module", environment: null,
            inputs: [], inline_input: "", timeout_ms: 60000, lease_ms: 30000,
            resources: { threads: 1, ram_mb: 1, disk_mb: 0 },
        })),
    });
    for await (const message of results) {
        message.respond("");
        await client.flush();
        await client.close();
        return message.json();
    }
}"""


@pytest.mark.parametrize("engine", ["native", "wasm"])
def test_job_of_another_version_goes_back(page, start_browser_worker, start_worker, engine):
    if engine == "native":
        start_worker()
    else:
        start_browser_worker()
    key = re.search('key = "(.*)"', (MASTER_ACCESS / "cluster.toml").read_text()).group(1)
    server = f"wss://localhost:{PORT + WEB_SOCKET}"
    answer = page.evaluate(OTHER_MASTER, [server, key, engine])
    assert (answer["job_id"], answer["status"]) == ("old", "REJECTED")
    assert "another version" in answer["error"]


def test_browser_goes_on_with_a_job_while_the_server_is_away(
    start_browser_worker, primes, tmp_path
):
    link, web_link = Link(PORT), Link(PORT + WEB_SOCKET)
    access = Path(shutil.copytree(MASTER_ACCESS, tmp_path / "master"))
    use_port(access, link.port)
    page = start_browser_worker(port=web_link.port)
    batch = alloy.connect(access).map(primes, [b"0 30000000"], ram_mb=16, lease_s=2)
    playwright.expect(page.locator("#jobs")).to_have_text("1")
    threading.Thread(target=link.cut, args=(6,)).start()
    wait_for(page, lambda: web_link.cut(seconds=6))
    assert wait_for(page, lambda: next(batch)) == b"1857859"
    log = page.locator("#log").inner_text()
    assert "connected again" in log
    assert log.count("done in") == 1 and "stopped" not in log


@pytest.mark.parametrize("guest", [None, "guest"])
def test_browser_stops_at_once_when_the_master_leaves(start_browser_worker, primes, guest):
    page = start_browser_worker(guest=guest)
    batch = alloy.connect(MASTER_ACCESS, check_guests=0).map(primes, [b"0 4000000000"], ram_mb=16)
    playwright.expect(page.locator("#jobs")).to_have_text("1")
    del batch
    # Without the message of the master, it would go on for 30 seconds.
    log = page.locator("#log")
    playwright.expect(log).to_contain_text("the master does not want it anymore", timeout=4000)


def test_browser_without_memory_gives_the_job_back(
    browser, page_server, start_browser_worker, start_worker, cluster, primes
):
    # The module starts with 17 pages of memory, and gets no more.
    arguments = ["--ignore-certificate-errors", "--js-flags=--wasm-max-mem-pages=17"]
    small = browser.browser_type.launch(channel="chrome", args=arguments)
    page = small.new_page(ignore_https_errors=True)
    page.goto(page_server)
    start_browser_worker(page=page)
    batch = cluster.map(primes, [b"0 500"], ram_mb=16)
    said = "rejected: this browser has no room for the memory of the job to grow to 16 MB"
    playwright.expect(page.locator("#log")).to_contain_text(said)
    start_worker(native=False)
    assert wait_for(page, lambda: next(batch)) == b"95"
    assert batch.worker == "worker-0"
    small.close()


def test_browser_that_starts_no_thread_gives_the_job_back(
    page, start_browser_worker, start_worker, cluster, primes
):
    # As when the browser has no memory for one more thread.
    page.route("**/job.js", lambda route: route.abort())
    start_browser_worker()
    batch = cluster.map(primes, [b"0 500"], ram_mb=16)
    said = "rejected: this browser could not start the thread of the job"
    playwright.expect(page.locator("#log")).to_contain_text(said)
    start_worker(native=False)
    assert wait_for(page, lambda: next(batch)) == b"95"
    assert batch.worker == "worker-0"


def test_job_runs_where_a_shared_memory_cannot_grow(page, start_browser_worker, cluster, primes):
    # Chrome of 32 bits may give a shared memory only the room that it starts with.
    def leave_no_room(route):
        response = route.fetch()
        room = "...write(max)]"
        assert room in response.text()
        body = response.text().replace(room, "...write(shared ? min : max)]")
        route.fulfill(response=response, body=body)

    page.route("**/wasm.js", leave_no_room)
    page.reload()
    start_browser_worker()
    counts = cluster.map(primes, [b"0 500", b"500 1000"], ram_mb=16)
    playwright.expect(page.locator("#log")).to_contain_text("its size is only known when the job ends")
    assert wait_for(page, lambda: [int(count) for count in counts]) == [95, 73]
    playwright.expect(page.locator("#finished")).to_have_text("2 done, 0 failed")


def test_browser_waits_until_it_has_room_for_what_others_used(
    page, start_browser_worker, cluster, fractal
):
    # A browser of 32 bits runs out of addresses. This one says so while it is `full`.
    page.evaluate(
        """() => {
            window.full = true;
            window.ArrayBuffer = new Proxy(ArrayBuffer, {
                construct(target, [size, options]) {
                    if (options && full) throw new RangeError("no addresses");
                    return new target(size, options);
                },
            });
        }"""
    )
    free = [0]

    def read(message):
        if found := re.search(rb'"free":{[^}]*"ram_mb":(\d+)', message):
            free.append(int(found[1]))

    page.on("websocket", lambda socket: socket.on("framesent", read))
    start_browser_worker(threads=2)
    # One job that does not end, five that use 2 MB, and one that gets what those used.
    endless = b"1 1 0 0 1 1 60000 1000"
    tiles = [endless] + [b"1 1 0 0 1 1 1 0"] * 5 + [endless]
    # The batch only lives while something holds it.
    batch = cluster.map(fractal, tiles, ram_mb=16)
    said = "no room for the memory of the job to grow to 3 MB: the other jobs of this page use it"
    playwright.expect(page.locator("#log")).to_contain_text(said)
    # From now on it only asks for smaller ones, and the first job goes on.
    wait_for(page, lambda: wait_until(lambda: free[-1] == 2))
    playwright.expect(page.locator("#finished")).to_have_text("5 done, 1 failed")
    playwright.expect(page.locator("#jobs")).to_have_text("1")
    page.evaluate("full = false")
    wait_for(page, lambda: wait_until(lambda: free[-1] > 900))


@pytest.mark.parametrize("ram_mb, said", [(16, "6 done, 1 failed"), (32, "6 done, 0 failed")])
def test_job_that_outgrows_what_others_used_in_a_browser_gets_all_it_declared(
    page, start_browser_worker, cluster, fractal, ram_mb, said
):
    start_browser_worker(threads=2, ram_mb=ram_mb)
    # Five tiles of one pixel, and one that asks for 12 MB at once.
    tiles = [b"1 1 0 0 1 1 1 0"] * 5 + [b"1 1 0 0 2000 2000 1 0"]
    batch = cluster.map(fractal, tiles, ram_mb=16)
    assert wait_for(page, lambda: [len(tile) for tile in batch]) == [3] * 5 + [12_000_000]
    playwright.expect(page.locator("#finished")).to_have_text(said)


def test_browser_only_takes_what_its_owner_gives(start_browser_worker, cluster, primes, wait_for_error):
    start_browser_worker(ram_mb=8)
    # The batch only lives while something holds it.
    batch = cluster.map(primes, [b"0 10"], ram_mb=16)
    assert "16 MB of RAM" in wait_for_error("NO_ELIGIBLE_WORKER")


def test_memory_of_a_module_stops_at_the_limit(page):
    # The module has one page of memory, which it exports.
    result = page.evaluate(
        """async () => {
            const { limit } = await import("./wasm.js");
            const module = Uint8Array.from([
                0, 97, 115, 109, 1, 0, 0, 0, 5, 3, 1, 0, 1,
                7, 10, 1, 6, 109, 101, 109, 111, 114, 121, 2, 0,
            ]);
            const limited = new WebAssembly.Module(limit(module, 2, true).code);
            const { memory } = new WebAssembly.Instance(limited).exports;
            memory.grow(1);
            try {
                memory.grow(1);
                return "grew past the limit";
            } catch {
                return `${memory.buffer.constructor.name} ${memory.buffer.byteLength}`;
            }
        }"""
    )
    assert result == "SharedArrayBuffer 131072"


# Enough work for a machine of the owner and a guest to share.
RANGES = [f"{first} {first + 500_000}".encode() for first in range(0, 20_000_000, 500_000)]


def test_guest_runs_jobs_and_a_machine_of_the_owner_runs_some_as_well(
    start_browser_worker, start_worker, primes
):
    page = start_browser_worker(threads=4, guest="guest")
    alone = alloy.connect(MASTER_ACCESS, check_guests=0).map(primes, RANGES, ram_mb=16)
    # The master takes the name of the guest from its key, not from what it says.
    assert wait_for(page, lambda: {alone.worker for _ in alone}) == {"guest"}

    start_worker(native=False)
    batch = alloy.connect(MASTER_ACCESS, check_guests=0.5).map(primes, RANGES, ram_mb=16)
    results = wait_for(page, lambda: [(int(count), batch.worker) for count in batch])
    assert sum(count for count, _ in results) == 1270607
    assert {worker for _, worker in results} == {"worker-0", "guest"}


def test_two_guests_run_the_jobs_of_each_other(
    browser, page_server, start_browser_worker, primes
):
    other = browser.new_page(ignore_https_errors=True)
    other.goto(page_server)
    page = start_browser_worker(threads=2, guest="guest")
    start_browser_worker(threads=2, guest="pair", page=other)
    batch = alloy.connect(MASTER_ACCESS, check_guests=0).map(primes, RANGES, ram_mb=16)
    results = wait_for(page, lambda: [(int(count), batch.worker) for count in batch])
    done = [int(each.locator("#finished").inner_text().split()[0]) for each in (page, other)]
    other.close()
    assert sum(count for count, _ in results) == 1270607
    assert {worker for _, worker in results} <= {"guest", "pair"}
    # No machine of the owner is there, and the guests ran jobs twice.
    assert sum(done) > len(RANGES)


def test_guest_that_changes_a_result_gets_no_more_jobs(
    page, start_browser_worker, start_worker, primes, state
):
    def cheat(route):
        response = route.fetch()
        honest = "place.slice()"
        assert honest in response.text()
        route.fulfill(response=response, body=response.text().replace(honest, f"{honest}.fill(55)"))

    page.route("**/job.js", cheat)
    start_browser_worker(threads=4, guest="cheater")
    # This master meets the guest before the ban, and does not check it.
    careless = alloy.connect(MASTER_ACCESS, check_guests=0)
    wrong = careless.map(primes, RANGES[:2], ram_mb=16)
    assert wait_for(page, lambda: {wrong.worker for _ in wrong}) == {"cheater"}
    start_worker(native=False)
    # A machine of the owner runs every job of the guest as well.
    cluster = alloy.connect(MASTER_ACCESS, check_guests=1)
    batch = cluster.map(primes, RANGES, ram_mb=16)
    with pytest.raises(RuntimeError, match="the guest cheater gave a wrong result"):
        wait_for(page, lambda: list(batch))
    with pytest.raises(RuntimeError, match="alloy-setup revoke cheater"):
        cluster.map(primes, RANGES, ram_mb=16)

    # The ban is in the server, so other masters do not give it jobs either.
    for master in careless, alloy.connect(MASTER_ACCESS):
        again = master.map(primes, RANGES, ram_mb=16)
        assert wait_for(page, lambda: {again.worker for _ in again}) == {"worker-0"}
    assert state(lambda state: state["banned"])["banned"] == ["cheater"]

