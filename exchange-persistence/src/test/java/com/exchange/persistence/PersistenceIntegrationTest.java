package com.exchange.persistence;

import com.exchange.core.book.BookType;
import com.exchange.core.book.OrderBook;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.Command;
import com.exchange.core.domain.Order;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.Journal;
import com.exchange.core.sim.OrderFlowGenerator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Engine -> write-behind persister -> MySQL -> parallel settlement -> reconciliation, end to end.
 * Few accounts on purpose: many trades hit the same balance rows, which is what provokes lock contention.
 */
@Tag("mysql")
class PersistenceIntegrationTest {
    static final List<SymbolConfig> SYMBOLS = List.of(
            new SymbolConfig(0, "INFY", 5_000, 15_000, BookType.ARRAY),
            new SymbolConfig(1, "TCS", 5_000, 15_000, BookType.TREE));
    static final int ACCOUNTS = 6;

    Database db;

    @BeforeEach
    void setUp() throws SQLException {
        db = TestDb.get();
        db.resetForTests();
        ReferenceData ref = new ReferenceData(db.dataSource());
        ref.upsertInstruments(SYMBOLS);
        ref.ensureAccounts(ACCOUNTS);
        LedgerService ledger = new LedgerService(db.dataSource());
        for (int a = 1; a <= ACCOUNTS; a++) {
            ledger.deposit(a, "INR", 1_000_000_000_000L, "seed-cash-" + a);
            for (SymbolConfig s : SYMBOLS) ledger.deposit(a, s.symbol(), 10_000_000, "seed-" + s.symbol() + "-" + a);
        }
    }

    @Test
    void everythingTheEngineDidEndsUpInMySqlAndTheBooksBalance() throws Exception {
        int n = 40_000;
        List<PersistedEvent> allEvents = Collections.synchronizedList(new ArrayList<>());
        MatchingEngine engine = new MatchingEngine(SYMBOLS, 1 << 16, ExecutionListener.NO_OP);
        WriteBehindPersister persister = new WriteBehindPersister(db.dataSource(), 1 << 16, 2_000).start();
        SettlementService settlement = new SettlementService(db.dataSource());
        AutoCloseable workers = settlement.startWorkers(3, 200);
        try (ExchangeCore core = new ExchangeCore(engine, Journal.NONE, 0,
                new ExchangeCore.Config(1 << 14, 1 << 16, 512, WaitStrategy.YIELDING, WaitStrategy.YIELDING))) {
            core.subscribe(persister).subscribe((e, s, end) -> allEvents.add(PersistedEvent.of(e))).start();
            OrderFlowGenerator gen = new OrderFlowGenerator(3, SYMBOLS.size(), 10_000, ACCOUNTS, 1);
            Command c = new Command();
            for (int i = 0; i < n; i++) core.submit(gen.next(c));
            core.awaitQuiescent(60_000);
            persister.awaitPersisted(n, 120_000);
        }
        awaitAllSettled(60_000);
        workers.close();
        persister.close();

        assertEquals(engine.lastTradeId(), count("SELECT COUNT(*) FROM trades"));
        assertTrue(engine.lastTradeId() > 1_000, "the flow should produce plenty of trades");
        // the watermark trails by one command: the last one might have been cut by a batch boundary
        assertEquals(n - 1, count("SELECT engine_seq FROM persistence_watermark"));
        assertEquals(0, persister.deadLetters());
        assertOrdersMatchEngine(engine);
        List<String> problems = new ReconciliationService(db.dataSource()).run();
        assertTrue(problems.isEmpty(), problems.toString());
        long ledgerTxns = count("SELECT COUNT(*) FROM ledger_transactions WHERE txn_type = 'TRADE'");
        assertEquals(engine.lastTradeId(), ledgerTxns);
        System.out.printf("persisted %,d events in %,d batches, %,d trades settled, deadlock retries=%d%n",
                persister.eventsWritten(), persister.batchesWritten(), settlement.settledCount(), Retry.totalRetries());

        // Crash-replay: feed every event again, in differently sized batches that split commands apart.
        // Idempotent writes must leave the database exactly as it was.
        String before = fingerprint();
        try (Connection conn = db.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            for (int i = 0; i < allEvents.size(); i += 777) {
                WriteBehindPersister.apply(conn, allEvents.subList(i, Math.min(allEvents.size(), i + 777)));
                conn.commit();
            }
        }
        assertEquals(0, settlement.settleNextBatch(500), "nothing new to settle");
        assertEquals(before, fingerprint());
        assertTrue(new ReconciliationService(db.dataSource()).run().isEmpty());
    }

    /**
     * Regression for a bug found by killing the app under load: a write batch ended between the TRADE events of
     * one aggressive order, the watermark claimed that order's sequence, and recovery (which skips sequences at
     * or below the watermark) never re-sent the remaining trades.
     */
    @Test
    void aBatchThatCutsACommandInHalfDoesNotLoseItsTailOnRecovery() throws Exception {
        List<PersistedEvent> events = new ArrayList<>();
        MatchingEngine engine = new MatchingEngine(SYMBOLS, 1 << 10, ExecutionListener.NO_OP);
        try (ExchangeCore core = new ExchangeCore(engine, Journal.NONE, 0, ExchangeCore.Config.defaults())) {
            core.subscribe((e, s, end) -> events.add(PersistedEvent.of(e))).start();
            Command c = new Command();
            // three resting sells at three prices, then one buy that sweeps all three (sequence 4)
            for (int i = 1; i <= 3; i++) {
                core.submit(c.newOrder(i, 1, 0, com.exchange.core.domain.Side.SELL,
                        com.exchange.core.domain.OrderType.LIMIT, 10_000 + i, 10));
            }
            core.submit(c.newOrder(4, 2, 0, com.exchange.core.domain.Side.BUY,
                    com.exchange.core.domain.OrderType.LIMIT, 10_010, 30));
            core.awaitQuiescent(5_000);
        }
        // the crash: only the events up to the first trade of sequence 4 reached MySQL
        int cut = 0;
        while (!(events.get(cut).sequence() == 4 && events.get(cut).type() == com.exchange.core.engine.EngineEvent.Type.TRADE)) cut++;
        try (Connection conn = db.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            WriteBehindPersister.apply(conn, events.subList(0, cut + 1));
            conn.commit();
        }
        long watermark = count("SELECT engine_seq FROM persistence_watermark");
        assertEquals(3, watermark, "sequence 4 is incomplete, so the watermark must not cover it");

        // the restart: recovery re-sends every event after the watermark
        try (Connection conn = db.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            WriteBehindPersister.apply(conn, events.stream().filter(e -> e.sequence() > watermark).toList());
            conn.commit();
        }
        assertEquals(3, count("SELECT COUNT(*) FROM trades"));
        assertEquals(0, count("SELECT COUNT(*) FROM orders WHERE open_quantity > 0"));
        assertTrue(new ReconciliationService(db.dataSource()).run().isEmpty());
    }

    private void assertOrdersMatchEngine(MatchingEngine engine) throws SQLException {
        Map<Long, Order> resting = new HashMap<>();
        for (OrderBook b : engine.books()) {
            for (var side : com.exchange.core.domain.Side.values()) b.forEachOrder(side, o -> resting.put(o.orderId, o));
        }
        int checked = 0;
        try (Connection c = db.dataSource().getConnection();
             ResultSet rs = c.createStatement().executeQuery(
                     "SELECT order_id, open_quantity, status, limit_price_paise FROM orders")) {
            while (rs.next()) {
                long id = rs.getLong(1);
                Order o = resting.get(id);
                if (o != null) {
                    assertEquals(o.remaining, rs.getLong(2), "open qty of resting order " + id);
                    assertEquals(o.price, rs.getLong(4), "price of resting order " + id);
                    assertTrue(rs.getString(3).equals("OPEN") || rs.getString(3).equals("PARTIALLY_FILLED"));
                } else {
                    assertEquals(0, rs.getLong(2), "order " + id + " is not in the book, so nothing is open");
                }
                checked++;
            }
        }
        assertEquals(resting.size(), count(
                "SELECT COUNT(*) FROM orders WHERE status IN ('OPEN','PARTIALLY_FILLED')"));
        assertTrue(checked > 10_000);
    }

    private void awaitAllSettled(long timeoutMillis) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (count("SELECT COUNT(*) FROM trades WHERE settlement_status = 'PENDING'") > 0) {
            if (System.currentTimeMillis() > deadline) throw new AssertionError("settlement did not finish");
            Thread.sleep(50);
        }
    }

    private String fingerprint() throws SQLException {
        return count("SELECT COUNT(*) FROM orders") + "/" + count("SELECT COALESCE(SUM(open_quantity),0) FROM orders")
                + "/" + count("SELECT COUNT(*) FROM trades") + "/" + count("SELECT COUNT(*) FROM ledger_entries")
                + "/" + count("SELECT COUNT(*) FROM order_rejections")
                + "/" + count("SELECT COALESCE(SUM(amount * account_id), 0) FROM balances")
                + "/" + count("SELECT COALESCE(SUM(CRC32(CONCAT(order_id, status, open_quantity, last_seq))), 0) FROM orders");
    }

    private long count(String sql) throws SQLException {
        try (Connection c = db.dataSource().getConnection(); ResultSet rs = c.createStatement().executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
