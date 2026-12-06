# Where work paused (Phase 6, in progress)

## Done in Phase 6 so far
- `exchange-app` module: `ExchangeApp` (startup order: MySQL → persister → recovery → journal → engine → gateway → HTTP),
  `AppConfig` (env vars), `MarketDataView` (L2 books from events, copy-on-write snapshots), `HttpApi` (Javalin REST +
  WebSocket `/ws/market`, conflated every 200 ms), `OrderResponses` (REST waits for its command's events),
  `Metrics` (Prometheus, `/metrics`), `EventAdapter` (replayed events → persister), dashboard `public/index.html`.
- Smoke-tested by hand: REST order → match → journal → MySQL → settlement → reconciliation OK.
- `LoadGenerator --mid=` option (the app's price band is 50,000–500,000 paise).

## Bugs found by kill -9 under load, and their fixes
1. **Watermark covered a half-written command** (a batch can end between the TRADE events of one order).
   Fix: `persistence_watermark` stores `maxSeq - 1`. Regression test
   `PersistenceIntegrationTest.aBatchThatCutsACommandInHalfDoesNotLoseItsTailOnRecovery` passes.
2. **Settlement SQL error on self-trade-only batches** (empty VALUES list). Fix: return early. Tests pass.
3. **Snapshot ahead of MySQL loses events forever** (events inside a snapshot can't be re-emitted, and their journal
   was compacted). Fix written but NOT yet tested: MySQL is treated as a journal consumer (like a Kafka offset):
   `SnapshotStore.write(seq, data, consumerSeq)` keeps the newest snapshot ≤ consumer, `SnapshotWriter(store, dir,
   LongSupplier)` compacts only up to it, `Recovery.recover(..., maxSnapshotSequence)` + `restoreLatest(engine, max)`,
   `WriteBehindPersister.durableWatermark()`, wired in `ExchangeApp`.

## Next steps
1. Add a core test to `RecoveryTest`: consumer at 1,500, snapshots at 1,000/2,000/3,000/4,000 (keep=2) → snapshot
   1,000 is kept, the journal after it is kept, and recovery with max 1,500 re-emits every event after 1,500.
2. Run the full test suite (`mvn install`, then `mvn -pl exchange-persistence -Pmysql-tests install`).
3. Rerun the crash loop from a clean state (kill every old app process first; fresh DB + data dir): 3 × kill -9
   under load → restart → check trade count == max trade id, reconciliation OK, 0 dead letters.
4. App tests (`MarketDataView`, `HttpApi` with DB off), Dockerfile, docker-compose (MySQL, app, Prometheus, Grafana),
   GitHub Actions CI, `docs/phase-6-application.md` (include these three bugs: great interview material).
5. Phase 7 (cloud deployment scripts), README with measured results, and retry `git push`.
