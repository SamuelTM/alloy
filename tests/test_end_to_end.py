"""Needs NATS running and the worker built. See the README.

Run with: .venv/bin/python tests/test_end_to_end.py
"""

import subprocess
import sys
import tempfile
from pathlib import Path

import alloy

ROOT = Path(__file__).parent.parent
MODULE = """
import os, time

def run(inputs):
    data = open(inputs[0], "rb").read()
    if data == b"fail":
        raise ValueError("broken on purpose")
    if data == b"slow":
        time.sleep(1)
    return data + b" " + str(os.getppid()).encode()
"""

worker = [ROOT / "target/debug/alloy-worker", "nats://127.0.0.1:4222", sys.executable]
workers = [subprocess.Popen(worker) for _ in range(2)]
try:
    with tempfile.TemporaryDirectory() as folder:
        module = Path(folder, "module.py")
        module.write_text(MODULE)
        cluster = alloy.connect()

        # The first job finishes last, but outputs keep the order of the inputs.
        outputs = [out.split() for out in cluster.map(module, [b"slow", b"a", b"b", b"c"])]
        assert [name for name, _ in outputs] == [b"slow", b"a", b"b", b"c"], outputs
        assert len({pid for _, pid in outputs}) == 2, "both workers should get jobs"

        # Payloads above the 1 MB message limit of NATS go through.
        big = b"x" * 5_000_000
        assert next(cluster.map(module, [big])).startswith(big)

        # A failing job raises with its traceback, and the workers keep going.
        batch = cluster.map(module, [b"fail", b"after"])
        try:
            next(batch)
            raise SystemExit("the failing job did not raise")
        except RuntimeError as error:
            assert "broken on purpose" in str(error), error
        assert next(batch).startswith(b"after")

        assert list(cluster.map(module, [])) == []
finally:
    for process in workers:
        process.kill()

print("ok")
