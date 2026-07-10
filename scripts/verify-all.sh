#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

cargo fmt --all -- --check
cargo test
scripts/verify-formal.sh
scripts/live-test.sh
scripts/evaluate-global.sh > /tmp/meerkat-global-evaluation.json
test -s /tmp/meerkat-global-evaluation.json
