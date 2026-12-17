"""Run with: python test_life.py"""

import json
import tempfile
from pathlib import Path

from life import new_world, run, step


def advance(world: dict, ticks: int) -> bytes:
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder, "job.json")
        path.write_text(json.dumps({"world": world, "ticks": ticks}))
        return run([str(path)])


# A blinker flips between horizontal and vertical.
assert step({11, 12, 13}, 5) == {7, 12, 17}

# A glider crosses the wrapping edges and returns to its start after 4 * size ticks.
glider = {"seed": 0, "size": 8, "tick": 0, "cells": [1, 10, 16, 17, 18]}
assert json.loads(advance(glider, 32))["cells"] == glider["cells"]

# Stopping at a checkpoint and resuming gives the same bytes as a single run.
world = new_world(seed=42, size=32)
assert advance(json.loads(advance(world, 50)), 50) == advance(world, 100)

print("ok")
