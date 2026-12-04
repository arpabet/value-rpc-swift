#!/bin/sh
#
# Copyright (c) 2026 Karagatan LLC.
# SPDX-License-Identifier: BUSL-1.1
#
# The benchmarks of the four pairs of the two clients and the two servers,
# over TCP on loopback: the Go client driver's "bench" scenario and vrpc-bench
# against the Go conformance server and the Swift twin. Each prints a line a
# shape, the nanoseconds an operation took.
#
#   conformance/bench.sh [seconds a shape, default 2]
#
# Needs Go and Swift. The programs are built into a temporary directory and
# the Swift products in release mode.
set -eu

SECS=${1:-2}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vrpc-bench.XXXXXX")
trap 'exec 3>&- 4>&- 2>/dev/null || true; wait; rm -rf "$WORK"' EXIT

echo "building the Go programs and the Swift products..."
(cd "$ROOT/conformance" && go build -o "$WORK/go-server" ./server && go build -o "$WORK/go-client" ./client)
swift build -c release --package-path "$ROOT" --product vrpc-bench >/dev/null
swift build -c release --package-path "$ROOT" --product vrpc-conformance-server >/dev/null
BIN=$(swift build -c release --package-path "$ROOT" --show-bin-path)

# Both servers run until their standard input closes.
mkfifo "$WORK/go.in" "$WORK/sw.in"
"$WORK/go-server" < "$WORK/go.in" > "$WORK/go.out" 2>&1 &
"$BIN/vrpc-conformance-server" < "$WORK/sw.in" > "$WORK/sw.out" 2>&1 &
exec 3>"$WORK/go.in" 4>"$WORK/sw.in"

address() {
    i=0
    while [ $i -lt 100 ]; do
        a=$(awk '/LISTENING tcp/{print $3; exit}' "$1")
        if [ -n "$a" ]; then
            echo "$a"
            return
        fi
        sleep 0.1
        i=$((i + 1))
    done
    echo "no LISTENING line in $1" >&2
    exit 1
}
GO=$(address "$WORK/go.out")
SW=$(address "$WORK/sw.out")

echo "== Go client -> Go server";       "$WORK/go-client" -tcp "$GO" -timeout 60000 "bench:$SECS" | grep BENCH
echo "== Go client -> Swift server";    "$WORK/go-client" -tcp "$SW" -timeout 60000 "bench:$SECS" | grep BENCH
echo "== Swift client -> Go server";    "$BIN/vrpc-bench" -seconds "$SECS" "$GO"
echo "== Swift client -> Swift server"; "$BIN/vrpc-bench" -seconds "$SECS" "$SW"
