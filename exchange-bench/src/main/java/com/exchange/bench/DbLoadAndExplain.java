package com.exchange.bench;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.Command;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.Journal;
import com.exchange.core.sim.OrderFlowGenerator;
import com.exchange.persistence.Database;
import com.exchange.persistence.LedgerService;
import com.exchange.persistence.ReconciliationService;
import com.exchange.persistence.ReferenceData;
import com.exchange.persistence.Retry;
import com.exchange.persistence.SettlementService;
import com.exchange.persistence.WriteBehindPersister;
import com.exchange.persistence.demo.IndexingDemo;

import java.sql.Connection;
import java.sql.ResultSet;
import java.util.List;

/**
 * Fills MySQL through the real pipeline (engine -> write-behind -> settlement), reports persistence and
 * settlement throughput, checks reconciliation, then compares query plans with and without indexes.
 *
 * <pre>
 * EXCHANGE_DB_URL=jdbc:mysql://localhost:3306/exchange java -cp benchmarks.jar com.exchange.bench.DbLoadAndExplain \
 *     --commands=500000 --accounts=200 --workers=4 --reset=true
 * </pre>
 */
public final class DbLoadAndExplain {
    public static void main(String[] args) throws Exception {
        int n = Integer.parseInt(Stats.arg(args, "commands", "500000"));
        int accounts = Integer.parseInt(Stats.arg(args, "accounts", "200"));
        int workers = Integer.parseInt(Stats.arg(args, "workers", "4"));
        boolean reset = Boolean.parseBoolean(Stats.arg(args, "reset", "false"));
        List<SymbolConfig> symbols = List.of(
                new SymbolConfig(0, "INFY", 5_000, 15_000, BookType.ARRAY),
                new SymbolConfig(1, "TCS", 5_000, 15_000, BookType.ARRAY),
                new SymbolConfig(2, "HDFC", 5_000, 15_000, BookType.ARRAY),
                new SymbolConfig(3, "RELI", 5_000, 15_000, BookType.ARRAY));

        try (Database db = new Database(Database.Config.fromEnv("exchange"))) {
            if (reset) db.resetForTests(); else db.migrate();
            ReferenceData ref = new ReferenceData(db.dataSource());
            ref.upsertInstruments(symbols);
            ref.ensureAccounts(accounts);
            LedgerService ledger = new LedgerService(db.dataSource());
            for (int a = 1; a <= accounts; a++) {
                ledger.deposit(a, "INR", 1_000_000_000_000L, "seed-cash-" + a);
                for (SymbolConfig s : symbols) ledger.deposit(a, s.symbol(), 100_000_000, "seed-" + s.symbol() + "-" + a);
            }

            MatchingEngine engine = new MatchingEngine(symbols, 1 << 20, ExecutionListener.NO_OP);
            WriteBehindPersister persister = new WriteBehindPersister(db.dataSource(), 1 << 17, 5_000).start();
            long t0 = System.nanoTime();
            try (ExchangeCore core = new ExchangeCore(engine, Journal.NONE, 0,
                    new ExchangeCore.Config(1 << 16, 1 << 18, 1024, WaitStrategy.YIELDING, WaitStrategy.YIELDING))) {
                core.subscribe(persister).start();
                OrderFlowGenerator gen = new OrderFlowGenerator(21, symbols.size(), 10_000, accounts, 1);
                Command c = new Command();
                for (int i = 0; i < n; i++) core.submit(gen.next(c));
                core.awaitQuiescent(120_000);
                long engineMs = (System.nanoTime() - t0) / 1_000_000;
                persister.awaitPersisted(n, 600_000);
                long persistMs = (System.nanoTime() - t0) / 1_000_000;
                System.out.printf("engine: %,d commands in %,d ms; MySQL caught up after %,d ms: %,d events in %,d batches "
                                + "(%,.0f events/s)%n", n, engineMs, persistMs, persister.eventsWritten(),
                        persister.batchesWritten(), persister.eventsWritten() / (persistMs / 1000.0));
            }
            persister.close();

            SettlementService settlement = new SettlementService(db.dataSource());
            long s0 = System.nanoTime();
            AutoCloseable w = settlement.startWorkers(workers, 500);
            while (count(db, "SELECT COUNT(*) FROM trades WHERE settlement_status = 'PENDING'") > 0) Thread.sleep(100);
            w.close();
            double secs = (System.nanoTime() - s0) / 1e9;
            System.out.printf("settlement: %,d trades with %d workers in %.1f s (%,.0f trades/s), deadlock retries=%d%n",
                    settlement.settledCount(), workers, secs, settlement.settledCount() / secs, Retry.totalRetries());

            List<String> problems = new ReconciliationService(db.dataSource()).run();
            System.out.println("reconciliation: " + (problems.isEmpty() ? "all invariants hold" : problems));
            System.out.printf("rows: orders=%,d trades=%,d ledger_entries=%,d%n", count(db, "SELECT COUNT(*) FROM orders"),
                    count(db, "SELECT COUNT(*) FROM trades"), count(db, "SELECT COUNT(*) FROM ledger_entries"));

            long busyAccount = count(db, "SELECT account_id FROM orders GROUP BY account_id ORDER BY COUNT(*) DESC LIMIT 1");
            long someOrder = count(db, "SELECT buy_order_id FROM trades ORDER BY trade_id DESC LIMIT 1");
            IndexingDemo demo = new IndexingDemo(db.dataSource());
            System.out.println("\nquery plans (median of 30 runs):");
            for (IndexingDemo.Result r : demo.run(demo.defaultCases(busyAccount, someOrder), 30)) {
                System.out.println(r);
            }
            try (Connection c = db.dataSource().getConnection()) {
                System.out.println("\nEXPLAIN ANALYZE, open orders with index:\n" + IndexingDemo.explainAnalyze(c,
                        com.exchange.persistence.QueryService.OPEN_ORDERS.formatted(""), busyAccount));
            }
        }
    }

    static long count(Database db, String sql) throws Exception {
        try (Connection c = db.dataSource().getConnection(); ResultSet rs = c.createStatement().executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
