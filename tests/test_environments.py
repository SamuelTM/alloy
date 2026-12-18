"""Needs Docker, the worker built, uv and internet access. See the README."""

import re
import subprocess

import pytest

PROJECT = """
[project]
name = "packages"
version = "0"
requires-python = ">=3.10"
dependencies = ["iniconfig==2.1.0"]
"""

SHOW_PACKAGE = """
import sys
from importlib.metadata import version

def run(inputs):
    return f"{version('iniconfig')} {sys.prefix}".encode()
"""


@pytest.fixture
def env(tmp_path):
    folder = tmp_path / "project"
    folder.mkdir()
    path = folder / "pyproject.toml"
    path.write_text(PROJECT)
    subprocess.run(["uv", "lock", "-q", "--project", folder], check=True)
    return path


def test_packages_are_installed_once_in_an_isolated_environment(
    start_worker, cluster, module, env, capfd
):
    start_worker()  # Cannot install, so it must not get these jobs.
    installer = start_worker(threads=3, allow_install=True)
    # On Windows, Python and the program that starts it take more than 100 MB.
    outputs = list(cluster.map(module(SHOW_PACKAGE), [b""] * 5, env=env, ram_mb=300))
    assert len(set(outputs)) == 1
    version, prefix = outputs[0].decode().split(" ", 1)
    assert version == "2.1.0"
    assert prefix.startswith(str(installer.args[1].parent.resolve()))
    assert capfd.readouterr().err.count("creating environment") == 1


def test_failed_installation_is_refused_with_the_error(
    start_worker, cluster, module, env, wait_for_error
):
    lock = env.with_name("uv.lock")
    # Still a valid lockfile, but the downloads will not match it.
    lock.write_text(re.sub("sha256:.", "sha256:0", lock.read_text()))
    start_worker(allow_install=True)
    # Kept in a variable, because alloy forgets batches that nobody reads.
    batch = cluster.map(module(SHOW_PACKAGE), [b""], env=env)
    errors = wait_for_error("NO_ELIGIBLE_WORKER")
    assert "ENV_SETUP_FAILED" in errors
    assert "Hash mismatch" in errors
    del batch


def test_outdated_lockfile_is_reported(cluster, module, env):
    env.write_text(PROJECT.replace("2.1.0", "2.0.0"))
    with pytest.raises(RuntimeError, match="run `uv lock`"):
        cluster.map(module(SHOW_PACKAGE), [b""], env=env)
