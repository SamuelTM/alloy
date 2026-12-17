"""Draw one strip of the Mandelbrot set. Needs numpy, which the node installs."""

import json

import numpy as np


def run(inputs: list[str]) -> bytes:
    with open(inputs[0]) as file:
        job = json.load(file)
    width, height = job["width"], job["height"]
    x = np.linspace(-2.2, 0.8, width)
    y = np.linspace(-1.2, 1.2, height)[job["top"] : job["bottom"]]
    c = x + 1j * y[:, None]

    z = np.zeros_like(c)
    iterations = np.zeros(c.shape, dtype=np.uint16)
    for _ in range(job["iterations"]):
        inside = np.abs(z) <= 2
        z[inside] = z[inside] ** 2 + c[inside]
        iterations += inside
    # Points that never escape belong to the set and stay black.
    shade = np.where(iterations == job["iterations"], 0, 40 + iterations * 8 % 216)
    return shade.astype(np.uint8).tobytes()
