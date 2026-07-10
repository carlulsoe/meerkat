#!/usr/bin/env bash
set -euo pipefail

run_kani() {
    local output
    local status
    output="$(mktemp)"
    trap 'rm -f "$output"' RETURN

    set +e
    cargo kani "$@" 2>&1 | tee "$output"
    status="${PIPESTATUS[0]}"
    set -e

    if ((status != 0)); then
        return "$status"
    fi

    if ! awk '
        /cover properties satisfied/ && $2 != $4 { unsatisfied = 1 }
        END { exit unsatisfied }
    ' "$output"; then
        echo "formal verification failed: at least one Kani cover property was unsatisfied" >&2
        return 1
    fi
}

run_kani -p quepaxa-core --default-unwind 16
run_kani -p quepaxa-sim --default-unwind 16
run_kani -p meerkat-kv --default-unwind 16
