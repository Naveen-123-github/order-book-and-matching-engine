# Exchange: a low-latency matching engine with MySQL as the system of record (Java 21)

[![ci](https://github.com/Naveen-123-github/order-book-and-matching-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/Naveen-123-github/order-book-and-matching-engine/actions/workflows/ci.yml)

A stock exchange core built from first principles: an in-memory price-time-priority matching engine, lock-free
ring buffers between threads, a hand-written write-ahead journal with crash recovery, MySQL for the ledger and
settlement, an NIO TCP gateway, a REST/WebSocket API with a live dashboard, Prometheus/Grafana, Docker and CI.
Every component exists to apply an operating-systems or database concept, and every number below was measured.

```
 TCP clients ──> gateway-io (NIO epoll) ─┐                               ┌─> gateway responses
 HTTP / WS ────> Jetty pool ─────────────┼─> MPSC ring ─> ENGINE thread ─┼─> market data (copy-on-write)
                                         │    journal append + group     ├─> metrics
                                         │    fsync, then outputs        └─> write-behind ─> MySQL (InnoDB)
                                         │    released (SPSC ring)                            ledger, settlement,
 snapshots (background) <─ engine pause ─┘                                                    reconciliation
```

## Results (measured in a 4-vCPU cloud container, Xeon 2.3 GHz, JDK 21 — rerun on your machine)
| What | Result |
|---|---|
| Correctness | differential test vs a naive reference engine: 600k random commands × 2 book types, identical event streams |
| Order book (JMH) | 72.8 ns/op (array book) vs 97.3 ns/op (TreeMap book) |
| Book latency | p50 161–277 ns, p99 0.8–1.0 µs; 3.1–3.7 M ops/s; object pool: 67.9 → 2.0 bytes allocated per command, 0 GCs |
| GC (max pause) | ZGC 3.9 ms, G1 25.1 ms, Parallel 545.8 ms |
| Queues | SPSC 11.4 / MPSC 9.2 / ArrayBlockingQueue 6.9 transfers per µs |
| Pipeline @200k cmds/s | busy-spin p50 2.57 µs, p99 45.6 µs (yielding p99 530 µs, parking p99 238 µs) |
| Durability | fsync p50 ~161 µs; group commit 20–46 commands per fsync; fsync-per-command caps at 5,680 cmds/s |
| Crash recovery | engine `kill -9` tests (FileChannel + mmap, incl. a real torn tail): exact state every round; 9.6M commands recovered in 178–278 ms |
| Whole app under `kill -9` | 3 crashes at 40k msgs/s with MySQL 234k–334k commands behind: 479,389 trades, no gaps, reconciliation clean, engine = MySQL (153,606 resting orders) |
| MySQL | write-behind ~29k events/s; set-based settlement 5,275 trades/s (690/s row-by-row); indexes 11×–341× faster; partition pruning verified |
| TCP gateway | 50k msgs/s on one connection: round trip p50 40.8 µs, p99 0.95 ms |

## Concepts, and where to find them
**Operating systems:** threads & CPU caches (single-writer engine, false-sharing padding — `concurrent/`), lock-free
SPSC/MPSC ring buffers with `VarHandle` release/acquire and CAS, wait strategies (spin/yield/park) and the
lost-wakeup problem, deadlock (JVM demo + lock ordering), memory management (object pools vs GC, ZGC/G1/Parallel),
file I/O (`FileChannel` vs `mmap`, page cache, `fsync`/`msync`, directory fsync, torn writes, atomic rename),
non-blocking sockets (`Selector`/epoll, partial reads/writes, TCP flow control as backpressure, Nagle), signals
(SIGTERM graceful shutdown vs SIGKILL), OS tuning (swappiness, THP, CPU isolation — `deploy/os-tuning.sh`).

**DBMS:** normalized schema (3NF) with Flyway migrations, double-entry ledger, ACID transactions, isolation levels
(lost update / double spend demos at READ COMMITTED vs REPEATABLE READ), pessimistic (`FOR UPDATE`) vs optimistic
(version) locking, InnoDB deadlocks and retry, `SKIP LOCKED` job queues, idempotency, write-behind batching,
indexing with `EXPLAIN` (composite, covering), range partitioning, reconciliation queries, WAL + checkpoints.

**Overview document (PDF):** [docs/Exchange-Project-Document.pdf](docs/Exchange-Project-Document.pdf): what the
project is, use cases, architecture, tech stack, concepts, results, how to run.

## Phases (each has a write-up with design choices, alternatives and interview questions)
1. [Matching engine](docs/phase-1-matching-engine.md) — price-time priority, LIMIT/MARKET/IOC/FOK, cancel/modify
2. [Concurrency & performance](docs/phase-2-concurrency-and-performance.md) — ring buffers, threading, JMH, GC
3. [Journal, snapshots, recovery](docs/phase-3-journal-snapshots-recovery.md) — WAL, group commit, crash tests
4. [MySQL](docs/phase-4-mysql.md) — ledger, settlement, isolation, deadlocks, indexing, partitioning
5. [TCP gateway](docs/phase-5-gateway.md) — NIO, binary protocol, backpressure, load generator
6. [The application](docs/phase-6-application.md) — API, dashboard, metrics, Docker, CI, three crash-test bugs
7. [Cloud deployment](docs/phase-7-cloud-deployment.md) — Terraform on AWS, OS tuning

## Run it
```bash
docker compose up -d --build              # MySQL + exchange + Prometheus + Grafana
open http://localhost:8080                # dashboard;  Grafana: http://localhost:3000
docker compose --profile load run --rm loadgen
```
Without Docker (needs JDK 21, Maven, and MySQL with a user `exchange`/`exchange` owning database `exchange`):
```bash
mvn -q -pl exchange-app -am package -DskipTests && java -jar exchange-app/target/exchange.jar
EXCHANGE_DB_ENABLED=false java -jar exchange-app/target/exchange.jar      # engine only, no MySQL
```
Tests and experiments:
```bash
mvn verify                                 # unit + differential tests
mvn verify -Pmysql-tests                   # + MySQL demos and end-to-end tests (database exchange_test)
scripts/crash-test.sh 5 channel            # kill -9 the engine, verify exact recovery
scripts/app-crash-test.sh 3                # kill -9 the whole app under load, verify MySQL
scripts/bench.sh                           # all benchmarks -> bench-results/
```

## API
`POST /api/orders` `{"accountId":1,"symbol":"INFY","side":"BUY","type":"LIMIT","price":150000,"quantity":10}` →
the command's events (accepted, fills, …). `DELETE /api/orders/{id}?symbol=INFY`, `PUT /api/orders/{id}`,
`GET /api/book/{symbol}`, `/api/trades/{symbol}`, `/api/orders/{id}`, `/api/accounts/{id}/orders|balances|statement`,
`/api/stats`, `/api/reconciliation`, `/metrics`, WebSocket `/ws/market`. Prices are integer paise.
Demo only: no authentication.

## Modules
`exchange-core` (no dependencies: engine, rings, journal, snapshots, recovery) · `exchange-persistence` (MySQL) ·
`exchange-gateway` (TCP) · `exchange-app` (service) · `exchange-bench` (JMH and harnesses)
