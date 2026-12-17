"""Draw the Mandelbrot set on the cluster, one strip per job.

This machine does not need numpy.
"""

import argparse
import json
import struct
import time
import zlib
from pathlib import Path

import alloy

FOLDER = Path(__file__).parent


def png(width: int, height: int, gray: bytes) -> bytes:
    def chunk(kind: bytes, data: bytes) -> bytes:
        checksum = zlib.crc32(kind + data)
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", checksum)

    rows = b"".join(b"\0" + gray[y * width : (y + 1) * width] for y in range(height))
    header = struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", header)
        + chunk(b"IDAT", zlib.compress(rows))
        + chunk(b"IEND", b"")
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--width", type=int, default=1500)
    parser.add_argument("--height", type=int, default=1200)
    parser.add_argument("--iterations", type=int, default=500)
    parser.add_argument("--strip", type=int, default=50, help="rows per job")
    parser.add_argument("--output", type=Path, default=Path("mandelbrot.png"))
    args = parser.parse_args()

    jobs = []
    for top in range(0, args.height, args.strip):
        job = {
            "width": args.width,
            "height": args.height,
            "iterations": args.iterations,
            "top": top,
            "bottom": min(top + args.strip, args.height),
        }
        jobs.append(json.dumps(job).encode())

    start = time.perf_counter()
    strips = alloy.connect().map(
        FOLDER / "mandelbrot.py",
        jobs,
        env=FOLDER / "pyproject.toml",
        ram_mb=300,
        disk_mb=200,
    )
    image = png(args.width, args.height, b"".join(strips))
    args.output.write_bytes(image)
    print(f"{len(jobs)} strips in {time.perf_counter() - start:.1f}s: {args.output}")


if __name__ == "__main__":
    main()
