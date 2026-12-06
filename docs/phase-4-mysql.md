# Phase 4: MySQL as the system of record

The engine is fast because it never waits for a database. MySQL is where everything that must be **permanent,
queryable and auditable** lives: accounts, orders, trades, and the money. This phase connects the two without
letting the database slow matching down, and uses the database the way a bank would.

## Architecture

```
 engine thread ──SPSC──> dispatcher ──put──> [bounded queue] ──drain──> db-writer thread ──batch tx──> MySQL
                                                                                                        │
                                       settlement workers (N) <── SELECT ... FOR UPDATE SKIP LOCKED ────┘
                                       double-entry ledger + balances, one transaction per batch
```

## Schema (`exchange-persistence/src/main/resources/db/migration/V1__core_schema.sql`, Flyway)

| Table | Purpose | Notable design |
|---|---|---|
| `accounts`, `instruments`, `assets` | reference data | `assets` lets the ledger hold cash (`INR`) and shares with one FK |
| `orders` | every accepted order | `last_seq` guard makes replayed events idempotent; filled qty is **not stored** (derived from `trades`: 3NF) |
| `order_rejections` | audit of rejects | no FKs on purpose (rejects can name unknown symbols) |
| `trades` | executions | engine-assigned `trade_id` = natural idempotency key; buyer/seller accounts **not copied** (they belong to `orders`) |
| `ledger_transactions`, `ledger_entries` | double-entry ledger | append-only; entries of a txn sum to 0 per asset; `UNIQUE(idempotency_key)`, `UNIQUE(trade_id)` |
| `balances` | running totals | deliberate denormalization of `SUM(ledger)`, kept in the **same transaction**, verified by reconciliation; `version` column for optimistic locking |
| `persistence_watermark` | how far the writer got | updated in the same transaction as each batch |
| `dead_letters` | poison events | the stream keeps flowing |

Money is `BIGINT` paise. Never `FLOAT`/`DOUBLE`; `DECIMAL` would also work but integers are faster and the engine
already uses them.

## DBMS concepts and where they are

| Concept | Where |
|---|---|
| **3NF** | `orders` vs `trades` (no copied account ids, no stored filled qty). The one exception (`balances`) is named, justified and checked. |
| **ACID transactions** | `Jdbc.inTransaction`; settlement moves cash + shares + ledger + trade status atomically |
| **Isolation levels & anomalies** | `demo/IsolationDemo` + `DemoTest`: lost update / double spend reproduced, three fixes, non-repeatable read RC vs RR |
| **Pessimistic locking** | `SELECT ... FOR UPDATE` (demo); exclusive-lock upserts in settlement |
| **Optimistic locking** | `version` column, `UPDATE ... WHERE version = ?` (demo) |
| **Deadlocks** | `demo/DbDeadlockDemo`: real InnoDB deadlock (error 1213), victim rollback, `SHOW ENGINE INNODB STATUS`; fixed by global lock order. `Retry` retries victims with backoff + jitter |
| **Lock upgrade deadlock** | `LedgerService`: `INSERT IGNORE` + `FOR UPDATE` = S then X; replaced by `INSERT ... ON DUPLICATE KEY UPDATE` (X immediately) |
| **Job queue in SQL** | `FOR UPDATE SKIP LOCKED` in `SettlementService.claim` |
| **Idempotency** | `INSERT IGNORE` on natural keys, `last_seq` guards, unique idempotency keys; tested by replaying all events in odd-sized batches |
| **Indexing** | composite, covering and index-merge plans; `demo/IndexingDemo` (results below) |
| **Batching** | JDBC batches + `rewriteBatchedStatements=true` -> multi-row INSERTs; set-based settlement |
| **WAL / redo log** | Phase 3's journal and InnoDB's redo log are the same idea at two layers (see below) |
| **Partitioning** | `docs/sql/partitioning.sql`: range by day, pruning in EXPLAIN, instant `DROP PARTITION`, and why the live table is not partitioned (no FKs on partitioned InnoDB tables) |
| **Connection pooling** | HikariCP, small pool |
| **Consistent read for reports** | `ReconciliationService` runs all checks in one REPEATABLE READ read-only transaction |

### The lost-update result worth remembering
Two concurrent withdrawals of 70 from a balance of 100, written as "SELECT balance, check in Java, UPDATE SET
balance = computed":

| Strategy | Isolation | Withdrawals that succeeded | Final balance |
|---|---|---|---|
| read-modify-write | READ COMMITTED | **2** (140 paid out of 100) | 30 |
| read-modify-write | **REPEATABLE READ** | **2** (still!) | 30 |
| `SELECT ... FOR UPDATE` | READ COMMITTED | 1 | 30 |
| version column (optimistic) | READ COMMITTED | 1 | 30 |
| `UPDATE ... WHERE balance >= 70` | READ COMMITTED | 1 | 30 |

MySQL's REPEATABLE READ does **not** prevent lost updates: the plain SELECT reads a snapshot, the second UPDATE
waits for the first and then overwrites it. (PostgreSQL's REPEATABLE READ would abort the second transaction with
a serialization error.) Isolation level is not a substitute for locking reads or atomic conditional updates.

## Measured results (same 4 vCPU container, MySQL 8.0.46 on the same machine; rerun yourself)

`DbLoadAndExplain --commands=500000 --accounts=200`:

| | Result |
|---|---|
| Write-behind | 727,022 events in 147 batches, ~29,000 events/s; MySQL caught up ~5 s after the engine finished |
| Settlement, per-trade statements (first version) | **690 trades/s** |
| Settlement, set-based (current) | **5,275 trades/s** (7.6x) |
| Settlement, 4 workers vs 1 | no gain (5,192/s): every batch touches nearly every balance row of 200 accounts, so workers serialize on hot rows. Next step: give each worker its own set of accounts. |
| Deadlock retries during the run | 0 (global lock order) |
| Reconciliation | all invariants hold (366k orders, 222k trades, 886k ledger entries) |

Query plans (median of 30 runs; `IGNORE INDEX` hides the index for the comparison):

| Query | With index | Without | Speed-up |
|---|---|---|---|
| open orders of an account | 0.65 ms, range on `idx_orders_account_status` | 6.99 ms, backward PK scan | 11x |
| cash statement (last 50 entries) | 0.39 ms, ref on `idx_ledger_account_asset`, no filesort | 17.0 ms, 441k rows via another index | 44x |
| trades of one order (`buy = ? OR sell = ?`) | 0.13 ms, **index_merge union** | 38.4 ms, full scan of 219k rows | 286x |
| count pending settlement | 0.07 ms, **covering index** ("Using index") | 24.1 ms, full scan | 341x |

Note the open-orders plan still says "Using filesort": the `IN ('OPEN','PARTIALLY_FILLED')` gives two ranges, so
rows are not globally ordered by `order_id`. With one status value the sort would disappear. A good thing to
point out yourself in an interview.

## The engine journal vs InnoDB's redo log
Both are write-ahead logs: append the change, fsync, then consider it committed; recover by replaying the log over
the last checkpoint (our snapshot, InnoDB's checkpoint LSN). Both use group commit to share fsyncs. Differences:
our journal logs *commands* (logical, works because the engine is deterministic), InnoDB's redo log records
*physical page changes*; InnoDB also has an undo log for rollback and MVCC, which an engine that never aborts does
not need.

## Running it
```
mvn -pl exchange-persistence -am install -DskipTests
mvn -pl exchange-persistence test -Pmysql-tests      # needs MySQL; EXCHANGE_DB_URL/USER/PASSWORD
java -cp exchange-bench/target/benchmarks.jar com.exchange.bench.DbLoadAndExplain --commands=500000 --reset=true
mysql exchange < docs/sql/partitioning.sql
```

## Interview questions this phase prepares you for
* *Why MySQL and not MongoDB for this?* Money needs multi-row ACID transactions, foreign keys, CHECK constraints,
  and ad-hoc SQL for audits and reconciliation. The high-rate, schema-light part (the order book itself) is not in
  a database at all; it is in memory with its own log.
* *What isolation level do you use and why?* READ COMMITTED for writes (no gap locks; we lock exactly what we
  need), REPEATABLE READ read-only for reconciliation (one consistent snapshot).
* *Show me a deadlock and how you prevented it.* (DbDeadlockDemo + lock ordering + retry as a safety net)
* *How do you make a write idempotent?*
* *What is a covering index? Index merge? Why is the leftmost prefix rule relevant here?*
* *Why do balances exist if they are derivable? How do you know they are right?* (reconciliation)
* *What happens if MySQL is down for 10 minutes?* The bounded queue fills, then backpressure slows the engine.
  The journal still has every command, so nothing is lost. A next step would be to let the engine keep going and
  have the persister catch up from the journal instead of from memory.
* *Partitioning: when and what are the limits?*
