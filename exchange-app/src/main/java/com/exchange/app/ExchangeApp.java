package com.exchange.app;

import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.FileChannelJournal;
import com.exchange.core.journal.Journal;
import com.exchange.core.journal.MappedJournal;
import com.exchange.core.recovery.Recovery;
import com.exchange.core.snapshot.SnapshotStore;
import com.exchange.core.snapshot.SnapshotWriter;
import com.exchange.gateway.GatewayServer;
import com.exchange.persistence.Database;
import com.exchange.persistence.LedgerService;
import com.exchange.persistence.QueryService;
import com.exchange.persistence.ReferenceData;
import com.exchange.persistence.Retry;
import com.exchange.persistence.SettlementService;
import com.exchange.persistence.WriteBehindPersister;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The deployable exchange. Startup order matters:
 * <ol>
 *   <li>MySQL: migrate schema, load reference data, seed demo accounts (idempotent)</li>
 *   <li>start the persister, then <b>recover</b> the engine (snapshot + journal replay), re-sending replayed
 *       events MySQL does not have yet (per its watermark)</li>
 *   <li>open the journal after the last recovered sequence, start engine/dispatcher threads</li>
 *   <li>only then open the doors: TCP gateway and HTTP API</li>
 * </ol>
 * Threads: engine, dispatcher and gateway-io are dedicated (critical path). Everything else (HTTP, WebSocket
 * broadcast, snapshots, settlement, metrics) runs on separate, bounded pools so it can never delay matching.
 */
public final class ExchangeApp implements AutoCloseable {
    final AppConfig config;
    Database db;
    WriteBehindPersister persister;
    SettlementService settlement;
    AutoCloseable settlementWorkers;
    QueryService queries;
    ExchangeCore core;
    Journal journal;
    SnapshotWriter snapshots;
    GatewayServer gateway;
    MarketDataView marketData;
    Metrics metrics;
    HttpApi http;
    Set<Long> accounts;
    final AtomicLong orderIds = new AtomicLong();
    Recovery.Result recovery;
    private final ScheduledExecutorService housekeeping = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "housekeeping");
        t.setDaemon(true);
        return t;
    });

    public ExchangeApp(AppConfig config) {
        this.config = config;
    }

    public ExchangeApp start() throws Exception {
        long t0 = System.currentTimeMillis();
        long persistedSeq = 0;
        long maxDbOrderId = 0;
        if (config.dbEnabled()) {
            db = new Database(Database.Config.fromEnv("exchange"));
            db.migrate();
            ReferenceData ref = new ReferenceData(db.dataSource());
            ref.upsertInstruments(config.symbols());
            ref.ensureAccounts(config.demoAccounts());
            LedgerService ledger = new LedgerService(db.dataSource());
            for (int a = 1; a <= config.demoAccounts(); a++) {
                // idempotency keys make these no-ops after the first start
                ledger.depositIfAbsent(a, "INR", 100_000_000_000L, "seed-cash-" + a);
                for (var s : config.symbols()) ledger.depositIfAbsent(a, s.symbol(), 1_000_000, "seed-" + s.symbol() + "-" + a);
            }
            accounts = ref.accountIds();
            queries = new QueryService(db.dataSource());
            persister = new WriteBehindPersister(db.dataSource(), 1 << 18, 5_000).start();
            settlement = new SettlementService(db.dataSource());
            try (Connection c = db.dataSource().getConnection();
                 ResultSet rs = c.createStatement().executeQuery(
                         "SELECT (SELECT engine_seq FROM persistence_watermark), (SELECT COALESCE(MAX(order_id),0) FROM orders)")) {
                rs.next();
                persistedSeq = rs.getLong(1);
                maxDbOrderId = rs.getLong(2);
            }
        } else {
            accounts = new HashSet<>();
            for (long a = 1; a <= config.demoAccounts(); a++) accounts.add(a);
        }

        // ---- recovery
        Path journalDir = config.dataDir().resolve("journal");
        SnapshotStore store = new SnapshotStore(config.dataDir().resolve("snapshots"), 2);
        EventAdapter replayed = persister != null ? new EventAdapter(persister, persistedSeq) : null;
        // With MySQL on, start from a snapshot MySQL has already passed, so the replay regenerates every event
        // it is missing (events folded into a snapshot can't be re-emitted).
        recovery = Recovery.recover(config.symbols(), 1 << 20, store, journalDir,
                replayed != null ? replayed : com.exchange.core.engine.ExecutionListener.NO_OP,
                persister != null ? persistedSeq : Long.MAX_VALUE);
        MatchingEngine engine = recovery.engine();
        System.out.printf("recovered to sequence %,d (snapshot %,d + %,d replayed, torn tail: %s) in %d ms; "
                        + "%,d replayed events re-sent to MySQL%n", recovery.lastSequence(), recovery.snapshotSequence(),
                recovery.replayed(), recovery.truncatedTornTail(), recovery.millis(), replayed == null ? 0 : replayed.forwarded);
        orderIds.set(Math.max(engine.maxOrderId(), maxDbOrderId));

        // ---- engine and subscribers
        journal = config.journalKind().equals("mmap")
                ? new MappedJournal(journalDir, 64 << 20, config.syncPolicy(), recovery.lastSequence())
                : new FileChannelJournal(journalDir, 64L << 20, config.syncPolicy(), recovery.lastSequence());
        final long dbWatermarkAtStart = persistedSeq;
        snapshots = persister == null ? new SnapshotWriter(store, journalDir)
                : new SnapshotWriter(store, journalDir, () -> Math.max(dbWatermarkAtStart, persister.durableWatermark()));
        marketData = new MarketDataView(config.symbols(), 10);
        marketData.initialiseFrom(engine);
        metrics = new Metrics();
        core = new ExchangeCore(engine, journal, recovery.lastSequence(),
                new ExchangeCore.Config(1 << 16, 1 << 18, 1024, config.waitStrategy(), config.waitStrategy()));
        gateway = new GatewayServer(core, orderIds, accounts::contains, config.gatewayPort(), true);
        core.onSnapshot(snapshots);
        if (persister != null) core.subscribe(persister);
        core.subscribe(gateway).subscribe(marketData).subscribe(metrics);
        core.start();
        registerGauges();

        if (settlement != null) settlementWorkers = settlement.startWorkers(config.settlementWorkers(), 500);
        housekeeping.scheduleAtFixedRate(this::snapshotIfDue, 5, 5, TimeUnit.SECONDS);

        gateway.start();
        http = new HttpApi(this).start(config.httpPort());
        System.out.printf("exchange up in %d ms: gateway tcp/%d, http/%d, journal=%s/%s%n",
                System.currentTimeMillis() - t0, gateway.port(), config.httpPort(), config.journalKind(), config.syncPolicy());
        return this;
    }

    private long lastSnapshotSeq = -1;

    private void snapshotIfDue() {
        long seq = core.processedSequence();
        if (lastSnapshotSeq < 0) lastSnapshotSeq = recovery.snapshotSequence();
        if (seq - lastSnapshotSeq >= config.snapshotEveryCommands()) {
            core.requestSnapshot();
            lastSnapshotSeq = seq;
        }
    }

    private void registerGauges() {
        metrics.gauge("exchange_engine_sequence", "Last committed engine sequence", core::processedSequence)
                .gauge("exchange_trades_total", "Trades executed (engine trade id)", () -> core.engine().lastTradeId())
                .gauge("exchange_resting_orders", "Orders resting in all books", marketData::restingOrders)
                .gauge("exchange_input_queue_depth", "Commands waiting for the engine", core::inputQueueDepth)
                .gauge("exchange_output_queue_depth", "Events waiting for the dispatcher", core::outputQueueDepth)
                .gauge("exchange_journal_committed_sequence", "Durable journal sequence", journal::committedSequence)
                .gauge("exchange_journal_commands_per_commit", "Group commit factor", () -> core.processor().averageBatchSize())
                .gauge("exchange_snapshot_sequence", "Last snapshot written", snapshots::lastWrittenSequence)
                .gauge("exchange_snapshot_pause_microseconds", "Engine pause for the last snapshot", snapshots::lastPauseMicros)
                .gauge("exchange_recovery_milliseconds", "Time spent in recovery at startup", () -> recovery.millis())
                .gauge("exchange_gateway_connections", "Open TCP sessions", gateway::connections)
                .gauge("exchange_gateway_frames_in_total", "Frames received", gateway::framesIn)
                .gauge("exchange_gateway_frames_out_total", "Frames sent", gateway::framesOut)
                .gauge("exchange_gateway_backpressure_pauses_total", "Reads paused because the engine was full", gateway::backpressurePauses)
                .gauge("exchange_gateway_slow_consumer_disconnects_total", "Sessions dropped for not reading", gateway::slowConsumerDisconnects);
        if (persister != null) {
            metrics.gauge("exchange_db_persisted_sequence", "Engine sequence stored in MySQL", persister::persistedSequence)
                    .gauge("exchange_db_lag_sequences", "Engine sequence minus persisted sequence",
                            () -> Math.max(0, core.processedSequence() - persister.persistedSequence()))
                    .gauge("exchange_db_queue_depth", "Events waiting to be written", persister::queueDepth)
                    .gauge("exchange_db_last_batch_microseconds", "Duration of the last write batch", persister::lastBatchMicros)
                    .gauge("exchange_db_dead_letters_total", "Events that could not be stored", persister::deadLetters)
                    .gauge("exchange_db_deadlock_retries_total", "Transactions retried after deadlock/lock timeout", Retry::totalRetries)
                    .gauge("exchange_settled_trades_total", "Trades settled by this process", settlement::settledCount);
        }
    }

    @Override
    public void close() throws Exception {
        System.out.println("shutting down: closing gateway, taking a final snapshot, draining queues");
        if (http != null) http.close();
        if (gateway != null) gateway.close();
        if (core != null) {
            core.requestSnapshot();
            core.awaitQuiescent(30_000);
        }
        housekeeping.shutdownNow();
        if (snapshots != null) snapshots.close();
        if (core != null) core.close();
        if (persister != null) {
            persister.awaitPersisted(core.processedSequence(), 60_000);
            persister.close();
        }
        if (settlementWorkers != null) settlementWorkers.close();
        if (journal != null) journal.close();
        if (db != null) db.close();
    }

    public static void main(String[] args) throws Exception {
        ExchangeApp app = new ExchangeApp(AppConfig.fromEnv());
        try {
            app.start();
        } catch (Exception e) {
            e.printStackTrace();
            try {
                app.close(); // release ports, flush what was journaled, stop threads
            } finally {
                System.exit(1);
            }
        }
        // SIGTERM (docker stop, Ctrl-C) runs the hook: graceful shutdown. SIGKILL skips it: the journal covers that.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                app.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, "shutdown"));
        Thread.currentThread().join();
    }
}
