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


def test_address_changes_without_new_keys(tmp_path):
    def run(*hosts: str) -> subprocess.CompletedProcess:
        return subprocess.run([SETUP, *hosts], cwd=tmp_path, capture_output=True, text=True)

    def files() -> dict[str, str]:
        names = ["master/cluster.toml", "worker/cluster.toml", "master/ca.pem"]
        names += ["server/server.pem", "server/nats.conf"]
        return {name: (tmp_path / "cluster" / name).read_text() for name in names}

    assert run("localhost").returncode == 0
    before = files()
    assert run("big.example", "10.1.2.3").returncode == 0
    after = files()

    for name in ["master/cluster.toml", "worker/cluster.toml"]:
        assert 'url = "tls://big.example:4222"' in after[name]
        # Only the address changed, so the keys are the same.
        assert after[name] == before[name].replace("localhost", "big.example")
    assert after["master/ca.pem"] == before["master/ca.pem"]
    assert after["server/nats.conf"] == before["server/nats.conf"]

    # The machines still trust the server, now at its new addresses.
    server = tmp_path / "cluster/server/server.pem"
    ca = tmp_path / "cluster/master/ca.pem"
    verify = ["openssl", "verify", "-CAfile", ca, server]
    assert subprocess.run(verify, capture_output=True).returncode == 0
    show = ["openssl", "x509", "-in", server, "-noout", "-text"]
    text = subprocess.run(show, capture_output=True, text=True).stdout
    assert "big.example" in text and "10.1.2.3" in text

    # Folders of older versions lack the key that signs the certificate.
    (tmp_path / "cluster/server/ca-key.pem").unlink()
    refused = run("other.example")
    assert refused.returncode != 0 and "start over" in refused.stderr


def test_unknown_key_cannot_connect(access, other_cluster):
    path = access / "cluster.toml"
    path.write_text(path.read_text().replace(read_key(access), read_key(other_cluster)))
    with pytest.raises(RuntimeError, match="(?i)authorization"):
        alloy.connect(access)


def test_server_with_another_certificate_is_not_trusted(access, other_cluster):
    shutil.copy(other_cluster / "ca.pem", access)
    with pytest.raises(RuntimeError, match="(?i)tls|certificate"):
        alloy.connect(access)
