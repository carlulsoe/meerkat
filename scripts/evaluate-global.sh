#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
cargo run --quiet -p quepaxa-sim --bin evaluate-global
