"""Needs NATS running. See the README."""

import shutil
import subprocess

import pytest

import alloy
from conftest import MASTER_ACCESS, ROOT, WORKER_ACCESS


def test_worker_key_cannot_send_jobs():
    with pytest.raises(RuntimeError, match="cannot manage the cluster"):
        alloy.connect(WORKER_ACCESS)


def test_unknown_key_cannot_connect(tmp_path):
    other = ROOT / "target/debug/alloy-setup"
    subprocess.run([other, "localhost"], cwd=tmp_path, check=True)
    access = tmp_path / "cluster/master"
    shutil.copy(MASTER_ACCESS / "ca.pem", access)
    with pytest.raises(RuntimeError, match="could not connect"):
        alloy.connect(access)


def test_server_with_another_certificate_is_not_trusted(tmp_path):
    subprocess.run(
        [ROOT / "target/debug/alloy-setup", "localhost"], cwd=tmp_path, check=True
    )
    access = tmp_path / "access"
    shutil.copytree(MASTER_ACCESS, access)
    shutil.copy(tmp_path / "cluster/master/ca.pem", access)
    with pytest.raises(RuntimeError, match="could not connect"):
        alloy.connect(access)
