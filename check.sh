#!/bin/sh
# Runs every check. Needs Docker and uv. See the README.
set -e
cd "$(dirname "$0")"
export PYTHONDONTWRITEBYTECODE=1
cargo fmt --all --check
cargo clippy -q --workspace --all-targets -- -D warnings
cargo test -q
cargo build -q
uv pip install -q pytest --reinstall-package alloy ./crates/alloy-python
.venv/bin/pytest -q -p no:cacheprovider tests
(cd examples/life && python3 test_life.py)
