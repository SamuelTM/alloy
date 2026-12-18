"""Draw a fractal on the cluster, with a job written in Rust, one tile per job.

At the end, it says how many tiles each machine drew. Build the job first, in
this folder:

    cargo build --release --target wasm32-unknown-unknown
"""

import argparse
import struct
import time
import zlib
from collections import Counter
from pathlib import Path

import alloy

MODULE = Path(__file__).parent / "target/wasm32-unknown-unknown/release/fractal.wasm"


def png(width: int, height: int, rgb: bytes) -> bytes:
    def chunk(kind: bytes, data: bytes) -> bytes:
        checksum = zlib.crc32(kind + data)
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", checksum)

    row = width * 3
    rows = b"".join(b"\0" + rgb[y * row : (y + 1) * row] for y in range(height))
    # 8 bits for each of red, green and blue.
    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", header)
        + chunk(b"IDAT", zlib.compress(rows))
        + chunk(b"IEND", b"")
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--width", type=int, default=3840)
    parser.add_argument("--height", type=int, default=2160)
    parser.add_argument("--tile", type=int, default=240, help="side of the tile of a job")
    parser.add_argument("--samples", type=int, default=3, help="points along a pixel")
    parser.add_argument("--iterations", type=int, default=1000)
    parser.add_argument("--output", type=Path, default=Path("fractal.png"))
    args = parser.parse_args()
    width, height = args.width, args.height

    tiles = [
        (left, top, min(args.tile, width - left), min(args.tile, height - top))
        for top in range(0, height, args.tile)
        for left in range(0, width, args.tile)
    ]
    jobs = [
        f"{width} {height} {left} {top} {wide} {tall} {args.samples} {args.iterations}"
        for left, top, wide, tall in tiles
    ]

    start = time.perf_counter()
    batch = alloy.connect().map(MODULE, [job.encode() for job in jobs], ram_mb=16)
    image = bytearray(width * height * 3)
    drawn = Counter()
    for (left, top, wide, tall), pixels in zip(tiles, batch):
        drawn[batch.worker] += 1
        for y in range(tall):
            at = ((top + y) * width + left) * 3
            image[at : at + wide * 3] = pixels[y * wide * 3 : (y + 1) * wide * 3]
    seconds = time.perf_counter() - start

    args.output.write_bytes(png(width, height, image))
    print(f"{len(tiles)} tiles in {seconds:.1f}s: {args.output}")
    for machine, count in drawn.most_common():
        print(f"  {machine}: {count} tiles")


if __name__ == "__main__":
    main()
