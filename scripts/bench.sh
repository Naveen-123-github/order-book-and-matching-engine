#!/usr/bin/env bash
# Runs every benchmark and latency harness and writes the output to bench-results/<timestamp>.txt.
# Usage: scripts/bench.sh [quick]
set -euo pipefail
cd "$(dirname "$0")/.."
mvn -q -pl exchange-bench -am package -DskipTests
JAR=exchange-bench/target/benchmarks.jar
OUT=bench-results/$(date +%Y%m%d-%H%M%S).txt
mkdir -p bench-results
JMH_OPTS="-wi 5 -i 5 -w 1 -r 2 -f 1"
[[ "${1:-}" == "quick" ]] && JMH_OPTS="-wi 2 -i 3 -w 1 -r 1 -f 1"

{
  echo "# $(date)  $(lscpu | grep 'Model name' | sed 's/ \+/ /g')  cpus=$(nproc)  java=$(java -version 2>&1 | head -1)"
  echo "## JMH"
  java -jar "$JAR" $JMH_OPTS "OrderBookBenchmark|QueueBenchmark" 2>&1 | sed -n '/^Benchmark/,$p'

  echo "## Per-operation latency (book type x pool)"
  for b in TREE ARRAY; do for p in 0 262144; do
    java -Xms4g -Xmx4g -cp "$JAR" com.exchange.bench.BookLatencyHarness --book=$b --pool=$p
  done; done

  echo "## Garbage collectors, pooling off"
  for gc in "-XX:+UseG1GC" "-XX:+UseZGC -XX:+ZGenerational" "-XX:+UseParallelGC"; do
    echo "== $gc"
    java -Xms4g -Xmx4g $gc -cp "$JAR" com.exchange.bench.BookLatencyHarness --book=ARRAY --pool=0
  done

  echo "## End-to-end pipeline by wait strategy (200k cmds/s)"
  for w in BUSY_SPIN YIELDING PARKING; do
    java -Xms2g -Xmx2g -cp "$JAR" com.exchange.bench.PipelineLatencyHarness --rate=200000 --seconds=10 --wait=$w
  done

  if java -cp "$JAR" com.exchange.bench.PipelineLatencyHarness --help 2>/dev/null | grep -q journal; then :; fi
} 2>&1 | grep -v -E "Picked up|deprecat" | tee "$OUT"
echo "results written to $OUT"
