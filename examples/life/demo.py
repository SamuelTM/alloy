"""Advance many Game of Life worlds and show the most populated one.

Runs on this machine by default, or on the cluster with --cluster.
"""

import argparse
import json
import tempfile
import time
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from life import new_world, run


def run_one(job: bytes) -> bytes:
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder, "input")
        path.write_bytes(job)
        return run([str(path)])


def run_local(jobs: list[bytes]) -> Iterator[bytes]:
    with ProcessPoolExecutor() as pool:
        yield from pool.map(run_one, jobs)


def run_cluster(jobs: list[bytes]) -> Iterator[bytes]:
    import alloy

    return alloy.connect().map(Path(__file__).with_name("life.py"), jobs, ram_mb=100)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worlds", type=int, default=100)
    parser.add_argument("--ticks", type=int, default=1000)
    parser.add_argument("--cluster", action="store_true")
    args = parser.parse_args()

    jobs = [
        json.dumps({"world": new_world(seed), "ticks": args.ticks}).encode()
        for seed in range(args.worlds)
    ]
    start = time.perf_counter()
    outputs = run_cluster(jobs) if args.cluster else run_local(jobs)
    results = [json.loads(output) for output in outputs]
    elapsed = time.perf_counter() - start

    best = max(results, key=lambda world: len(world["cells"]))
    print(f"{len(results)} worlds, {args.ticks} ticks each, {elapsed:.1f}s")
    print(f"Winner: seed {best['seed']} with {len(best['cells'])} live cells")


if __name__ == "__main__":
    main()
