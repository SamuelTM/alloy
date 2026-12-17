"""Game of Life demo: advance many random worlds and find the most populated one.

`run` follows the alloy Python contract: input file paths in, output bytes out.
"""

import json
import random
from collections import Counter


def new_world(seed: int, size: int = 128, density: float = 0.3) -> dict:
    rng = random.Random(seed)
    cells = [i for i in range(size * size) if rng.random() < density]
    return {"seed": seed, "size": size, "tick": 0, "cells": cells}


def step(cells: set[int], size: int) -> set[int]:
    """Advance one tick on a board whose edges wrap around."""
    neighbors = Counter()
    for cell in cells:
        y, x = divmod(cell, size)
        up, down = (y - 1) % size * size, (y + 1) % size * size
        row, left, right = y * size, (x - 1) % size, (x + 1) % size
        neighbors.update(
            (up + left, up + x, up + right, row + left, row + right,
             down + left, down + x, down + right)
        )
    return {c for c, n in neighbors.items() if n == 3 or (n == 2 and c in cells)}


def run(inputs: list[str]) -> bytes:
    with open(inputs[0], "rb") as file:
        job = json.load(file)
    world = job["world"]
    cells = set(world["cells"])
    for _ in range(job["ticks"]):
        cells = step(cells, world["size"])
    # Sorted so that equal worlds always produce equal bytes.
    result = {**world, "tick": world["tick"] + job["ticks"], "cells": sorted(cells)}
    return json.dumps(result).encode()
