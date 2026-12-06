#!/usr/bin/env bash
# Kill the engine with SIGKILL at random moments and check that recovery always rebuilds the exact state.
# Usage: scripts/crash-test.sh [rounds] [channel|mmap]
set -euo pipefail
cd "$(dirname "$0")/.."
ROUNDS=${1:-5}
KIND=${2:-channel}
DIR=data/crash-test-$KIND
rm -rf "$DIR"
mvn -q -pl exchange-bench -am package -DskipTests
JAR=exchange-bench/target/benchmarks.jar
for i in $(seq 1 "$ROUNDS"); do
  java -Xmx2g -cp "$JAR" com.exchange.bench.CrashRecoveryCheck run --dir="$DIR" --journal="$KIND" > "$DIR.run.log" 2>&1 &
  PID=$!
  SLEEP=$(( (RANDOM % 4) + 2 ))
  sleep "$SLEEP"
  kill -9 "$PID"
  wait "$PID" 2>/dev/null || true
  echo "round $i: killed after ${SLEEP}s; last progress: $(grep running "$DIR.run.log" | tail -1)"
  java -Xmx2g -cp "$JAR" com.exchange.bench.CrashRecoveryCheck verify --dir="$DIR" --journal="$KIND" 2>&1 | grep -v "Picked up"
done
