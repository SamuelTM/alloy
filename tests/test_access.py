"""Needs Docker. See the README."""

import re
import shutil
import subprocess
from pathlib import Path

import pytest

import alloy
from conftest import MASTER_ACCESS, SETUP, WORKER_ACCESS


def test_worker_key_cannot_send_jobs():
    with pytest.raises(RuntimeError, match="cannot manage the cluster"):
        alloy.connect(WORKER_ACCESS)


@pytest.fixture
def other_cluster(tmp_path):
    """Files of a cluster whose server is not running."""
    subprocess.run([SETUP, "localhost"], cwd=tmp_path, check=True)
    return tmp_path / "cluster/master"


@pytest.fixture
def access(tmp_path):
    """A copy of the valid files, for tests to change."""
    return Path(shutil.copytree(MASTER_ACCESS, tmp_path / "access"))


def read_key(folder: Path) -> str:
    return re.search('key = "(.*)"', (folder / "cluster.toml").read_text())[1]


def test_unknown_key_cannot_connect(access, other_cluster):
    path = access / "cluster.toml"
    path.write_text(path.read_text().replace(read_key(access), read_key(other_cluster)))
    with pytest.raises(RuntimeError, match="(?i)authorization"):
        alloy.connect(access)


def test_server_with_another_certificate_is_not_trusted(access, other_cluster):
    shutil.copy(other_cluster / "ca.pem", access)
    with pytest.raises(RuntimeError, match="(?i)tls|certificate"):
        alloy.connect(access)
