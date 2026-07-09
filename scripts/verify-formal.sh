#!/usr/bin/env bash
set -euo pipefail

cargo kani -p quepaxa-core --default-unwind 16
cargo kani -p quepaxa-sim --default-unwind 16
cargo kani -p meerkat-kv --default-unwind 16
