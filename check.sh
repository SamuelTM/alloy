#!/bin/sh
# Runs every check. Needs Docker, uv and the Rust target wasm32-unknown-unknown.
# The checks of the worker in a browser also need Chrome. See the README.
set -e
cd "$(dirname "$0")"
export PYTHONDONTWRITEBYTECODE=1
cargo fmt --all --check
cargo clippy -q --workspace --all-targets -- -D warnings
cargo test -q
for example in fractal primes; do
    (cd examples/$example && cargo fmt --check && cargo test -q &&
        cargo clippy -q --target wasm32-unknown-unknown -- -D warnings)
done
cargo build -q
uv pip install -q pytest playwright --reinstall-package alloy ./crates/alloy-python
.venv/bin/pytest -q -p no:cacheprovider tests
(cd examples/life && python3 test_life.py)
