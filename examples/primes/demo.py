"""Count prime numbers on the cluster, with a job written in Rust.

Build the job first, in this folder:

    cargo build --release --target wasm32-unknown-unknown
"""

import time
from pathlib import Path

import alloy

MODULE = Path(__file__).parent / "target/wasm32-unknown-unknown/release/primes.wasm"
LAST = 20_000_000
STEP = 500_000


def main() -> None:
    ranges = [f"{first} {first + STEP}".encode() for first in range(0, LAST, STEP)]
    start = time.perf_counter()
    counts = alloy.connect().map(MODULE, ranges, ram_mb=16)
    total = sum(int(count) for count in counts)
    print(f"{total} primes below {LAST} in {time.perf_counter() - start:.1f}s")


if __name__ == "__main__":
    main()
