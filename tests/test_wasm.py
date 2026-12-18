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


def test_wasm_job_cannot_ask_for_what_it_cannot_use(cluster, primes):
    for options in {"threads": 2}, {"vram_mb": 100}:
        with pytest.raises(RuntimeError, match="a wasm module"):
            cluster.map(primes, [b"0 10"], **options)
