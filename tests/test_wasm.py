"""Needs Docker, the worker built, and Rust with the target wasm32-unknown-unknown."""

import pytest


def test_rust_job_runs_on_a_node_without_python(start_worker, cluster, primes):
    start_worker(native=False)
    counts = cluster.map(primes, [b"0 500", b"500 1000"], ram_mb=16)
    assert [int(count) for count in counts] == [95, 73]


def test_panic_in_a_rust_job_raises(start_worker, cluster, primes):
    start_worker()
    batch = cluster.map(primes, [b"no numbers", b"0 10"], ram_mb=16)
    with pytest.raises(RuntimeError, match="(?s)Exception.*unreachable"):
        next(batch)
    assert next(batch) == b"4"


def test_rust_job_that_needs_more_memory_than_it_declared_fails(start_worker, cluster, primes):
    start_worker()
    # A module in Rust starts with 1 MB of memory or more.
    with pytest.raises(RuntimeError, match="ResourceLimitExceeded"):
        next(cluster.map(primes, [b"0 10"], ram_mb=0))


@pytest.mark.parametrize("ram_mb, stopped", [(16, 1), (32, 0)])
def test_rust_job_gets_what_others_used_and_then_all_it_declared(
    start_worker, cluster, fractal, tmp_path, ram_mb, stopped
):
    # Five tiles of one pixel, and one of 12 MB.
    tiles = [b"1 1 0 0 1 1 1 0"] * 5 + [b"1 1 0 0 2000 2000 1 0"]
    with open(tmp_path / "log", "w") as log:
        start_worker(threads=2, ram_mb=ram_mb, native=False, output=log)
        sizes = [len(tile) for tile in cluster.map(fractal, tiles, ram_mb=16)]
    assert sizes == [3] * 5 + [12_000_000]
    # Without 16 MB for each thread, the last one first got as little as the others used.
    log = (tmp_path / "log").read_text()
    assert log.count("done in") == 6
    assert log.count("failed (ResourceLimitExceeded)") == stopped


def test_wasm_job_cannot_ask_for_what_it_cannot_use(cluster, primes):
    for options in {"threads": 2}, {"vram_mb": 100}:
        with pytest.raises(RuntimeError, match="a wasm module"):
            cluster.map(primes, [b"0 10"], **options)
