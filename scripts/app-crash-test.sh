#!/usr/bin/env bash
# End-to-end durability test of the whole application: kill -9 the exchange while it is under load (MySQL behind
# the engine), restart, and check MySQL ends up with exactly what the engine did.
#   usage: scripts/app-crash-test.sh [rounds]   (needs a local MySQL with an empty database `exchange_app`)
set -u
ROUNDS=${1:-3}
R=$(cd "$(dirname "$0")/.." && pwd)
WORK=${WORK:-$(mktemp -d)}
mkdir -p "$WORK"
JAR=$R/exchange-app/target/exchange.jar
HDR=$(find ~/.m2 -name 'HdrHistogram-2.2.2.jar' | head -1)
DB=${DB:-exchange_app}
export EXCHANGE_DB_URL=jdbc:mysql://localhost:3306/$DB EXCHANGE_DATA_DIR=$WORK/data EXCHANGE_SNAPSHOT_EVERY=150000

if pgrep -f exchange.jar >/dev/null || (exec 3<>/dev/tcp/127.0.0.1/8080) 2>/dev/null; then
  echo "an exchange is already running or port 8080 is taken; stop it first"; exit 1
fi
start() {
  java -jar "$JAR" > "$WORK/run-$1.log" 2>&1 &
  PID=$!
  for _ in $(seq 120); do curl -sf localhost:8080/api/health >/dev/null && break; sleep 0.5; done
  if ! curl -sf localhost:8080/api/health >/dev/null; then
    echo "exchange did not start:"; tail -20 "$WORK/run-$1.log"; kill -9 "$PID" 2>/dev/null; exit 1
  fi
  grep -h 'recovered to' "$WORK/run-$1.log"
}
for round in $(seq "$ROUNDS"); do
  start "$round"
  java -cp "$JAR:$HDR" com.exchange.gateway.LoadGenerator --connections=2 --rate=40000 --seconds=60 --warmup=1 --mid=100000 > /dev/null 2>&1 &
  LOAD=$!
  sleep $((6 + round * 3))
  echo "round $round, just before kill -9: $(curl -s localhost:8080/api/stats)"
  kill -9 "$PID"; kill -9 "$LOAD" 2>/dev/null; wait "$PID" "$LOAD" 2>/dev/null; sleep 1
  echo "  MySQL watermark at the crash: $(mysql -uroot -N -e "SELECT engine_seq FROM $DB.persistence_watermark")"
done
start final
for _ in $(seq 180); do
  s=$(curl -s localhost:8080/api/stats)
  eng=$(echo "$s" | sed -E 's/.*"engineSequence":([0-9]+).*/\1/'); db=$(echo "$s" | sed -E 's/.*"dbPersistedSequence":([0-9]+).*/\1/')
  pend=$(mysql -uroot -N -e "SELECT COUNT(*) FROM $DB.trades WHERE settlement_status='PENDING'")
  [ "$eng" = "$db" ] && [ "$pend" = 0 ] && break; sleep 1
done
echo "after restart: $s"
echo "reconciliation: $(curl -s localhost:8080/api/reconciliation)"
mysql -uroot -N "$DB" -e "SELECT CONCAT('trades in MySQL=', COUNT(*), ', max trade id=', MAX(trade_id), ', unsettled=', SUM(settlement_status<>'SETTLED')) FROM trades;
  SELECT CONCAT('dead letters=', COUNT(*)) FROM dead_letters;
  SELECT CONCAT('open orders in MySQL=', COUNT(*)) FROM orders WHERE status IN ('OPEN','PARTIALLY_FILLED');"
echo "engine trade id: $(echo "$s" | sed -E 's/.*"trades":([0-9]+).*/\1/'), resting orders in engine: $(curl -s localhost:8080/api/market | grep -o '"orders":[0-9]*' | awk -F: '{n+=$2} END {print n}') (top 10 levels only)"
echo "files: $(ls "$WORK/data/snapshots" | tr '\n' ' ') | $(ls "$WORK/data/journal" | tr '\n' ' ')"
kill "$PID"; wait "$PID" 2>/dev/null
grep -h 'shutting down' "$WORK/run-final.log"
