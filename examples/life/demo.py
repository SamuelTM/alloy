"""Run the demo on this machine only: python demo.py [worlds] [ticks]"""

import json
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from life import new_world, run


def main() -> None:
    worlds = int(sys.argv[1]) if len(sys.argv) > 1 else 100
    ticks = int(sys.argv[2]) if len(sys.argv) > 2 else 1000

    with tempfile.TemporaryDirectory() as folder, ProcessPoolExecutor() as pool:
        jobs = []
        for seed in range(worlds):
            path = Path(folder, f"{seed}.json")
            path.write_text(json.dumps({"world": new_world(seed), "ticks": ticks}))
            jobs.append([str(path)])

        start = time.perf_counter()
        results = [json.loads(output) for output in pool.map(run, jobs)]
        elapsed = time.perf_counter() - start

    best = max(results, key=lambda world: len(world["cells"]))
    print(f"{len(results)} worlds, {ticks} ticks each, {elapsed:.1f}s")
    print(f"Winner: seed {best['seed']} with {len(best['cells'])} live cells")


if __name__ == "__main__":
    main()
