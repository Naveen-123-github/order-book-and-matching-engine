package com.exchange.persistence;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Settles trades: moves cash from buyer to seller and shares from seller to buyer, through the ledger.
 *
 * <p>Several workers can run at once:
 * <ol>
 *   <li>Each claims a batch of PENDING trades with {@code SELECT ... FOR UPDATE SKIP LOCKED}: rows another
 *       worker has locked are skipped rather than waited for, so workers split the queue between them
 *       (the standard "database as a job queue" pattern).</li>
 *   <li>It locks and updates every balance row the batch touches in one statement, in one global order (account, asset).
 *       Lock ordering removes the circular wait, one of the four Coffman conditions, so workers can block
 *       each other briefly but cannot deadlock. {@code DbDeadlockDemo} shows what happens without it.</li>
 *   <li>Each trade is one balanced ledger transaction with unique key {@code trade:<id>}: the claim (FOR UPDATE on
 *       PENDING rows) already prevents double settlement, and the unique key is the database-level backstop.</li>
 *   <li>Set-at-a-time SQL: about six round trips per batch whatever its size, instead of several per trade.</li>
 * </ol>
 * READ COMMITTED: we lock exactly the rows we read; REPEATABLE READ would add gap locks we do not need.
 */
public final class SettlementService {
    public static final String CASH = "INR";

    private final DataSource ds;
    private final AtomicLong settled = new AtomicLong();

    public SettlementService(DataSource ds) {
        this.ds = ds;
    }

    record PendingTrade(long tradeId, String symbol, long price, long quantity, long buyer, long seller) {
    }

    /** @return number of trades settled (0 when the queue is empty). */
    public int settleNextBatch(int limit) throws SQLException {
        int n = Retry.withRetry(10, () -> Jdbc.inTransaction(ds, Connection.TRANSACTION_READ_COMMITTED, c -> {
            List<PendingTrade> batch = claim(c, limit);
            if (batch.isEmpty()) return 0;
            Map<Long, List<LedgerService.Leg>> legsByTrade = new LinkedHashMap<>();
            for (PendingTrade t : batch) {
                long cash = Math.multiplyExact(t.price(), t.quantity());
                legsByTrade.put(t.tradeId(), LedgerService.net(List.of(
                        new LedgerService.Leg(t.buyer(), CASH, -cash),
                        new LedgerService.Leg(t.seller(), CASH, cash),
                        new LedgerService.Leg(t.buyer(), t.symbol(), t.quantity()),
                        new LedgerService.Leg(t.seller(), t.symbol(), -t.quantity()))));
            }
            applyNetBalanceChanges(c, legsByTrade.values());
            writeLedger(c, legsByTrade);
            markSettled(c, batch);
            return batch.size();
        }));
        settled.addAndGet(n);
        return n;
    }

    /**
     * Lock and update every balance row the batch touches with ONE statement. The rows are listed sorted by
     * (account, asset) and InnoDB locks them in that order, so concurrent workers cannot form a cycle. Deltas are
     * netted per row first: 500 trades between 200 accounts become a few hundred row updates, not 2,000.
     */
    private static void applyNetBalanceChanges(Connection c, java.util.Collection<List<LedgerService.Leg>> legs)
            throws SQLException {
        TreeMap<String, long[]> net = new TreeMap<>(BALANCE_KEY_ORDER);
        for (List<LedgerService.Leg> trade : legs) {
            for (LedgerService.Leg leg : trade) {
                net.computeIfAbsent(leg.accountId() + "|" + leg.asset(), k -> new long[1])[0] += leg.amount();
            }
        }
        // A batch made only of self-trades (same account on both sides) nets to nothing: no rows to touch, and an
        // INSERT with an empty VALUES list would be a syntax error.
        if (net.isEmpty()) return;
        StringBuilder sql = new StringBuilder("INSERT INTO balances (account_id, asset_code, amount, version) VALUES ");
        int i = 0;
        for (int k = 0; k < net.size(); k++) sql.append(k == 0 ? "" : ",").append("(?, ?, ?, 1)");
        sql.append(" AS d ON DUPLICATE KEY UPDATE amount = balances.amount + d.amount, version = balances.version + 1");
        try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
            for (Map.Entry<String, long[]> e : net.entrySet()) {
                int bar = e.getKey().indexOf('|');
                ps.setLong(++i, Long.parseLong(e.getKey().substring(0, bar)));
                ps.setString(++i, e.getKey().substring(bar + 1));
                ps.setLong(++i, e.getValue()[0]);
            }
            ps.executeUpdate();
        }
    }

    /** One ledger transaction per trade (idempotency key trade:<id>), all entries in one multi-row insert. */
    private static void writeLedger(Connection c, Map<Long, List<LedgerService.Leg>> legsByTrade) throws SQLException {
        try (PreparedStatement txn = c.prepareStatement(
                "INSERT INTO ledger_transactions (txn_type, idempotency_key, trade_id) VALUES ('TRADE', ?, ?)")) {
            for (Long tradeId : legsByTrade.keySet()) {
                txn.setString(1, "trade:" + tradeId);
                txn.setLong(2, tradeId);
                txn.addBatch();
            }
            txn.executeBatch(); // a duplicate key here means double settlement: the whole batch rolls back
        }
        Map<Long, Long> txnIdByTrade = new java.util.HashMap<>();
        StringBuilder in = new StringBuilder();
        for (int k = 0; k < legsByTrade.size(); k++) in.append(k == 0 ? "?" : ",?");
        try (PreparedStatement q = c.prepareStatement(
                "SELECT trade_id, txn_id FROM ledger_transactions WHERE trade_id IN (" + in + ")")) {
            int i = 0;
            for (Long tradeId : legsByTrade.keySet()) q.setLong(++i, tradeId);
            try (ResultSet rs = q.executeQuery()) {
                while (rs.next()) txnIdByTrade.put(rs.getLong(1), rs.getLong(2));
            }
        }
        try (PreparedStatement entry = c.prepareStatement(
                "INSERT INTO ledger_entries (txn_id, account_id, asset_code, amount) VALUES (?, ?, ?, ?)")) {
            for (Map.Entry<Long, List<LedgerService.Leg>> e : legsByTrade.entrySet()) {
                long txnId = txnIdByTrade.get(e.getKey());
                for (LedgerService.Leg leg : e.getValue()) {
                    entry.setLong(1, txnId);
                    entry.setLong(2, leg.accountId());
                    entry.setString(3, leg.asset());
                    entry.setLong(4, leg.amount());
                    entry.addBatch();
                }
            }
            entry.executeBatch();
        }
    }

    private static final java.util.Comparator<String> BALANCE_KEY_ORDER = (a, b) -> {
        long accA = Long.parseLong(a.substring(0, a.indexOf('|')));
        long accB = Long.parseLong(b.substring(0, b.indexOf('|')));
        return accA != accB ? Long.compare(accA, accB) : a.compareTo(b);
    };

    private static List<PendingTrade> claim(Connection c, int limit) throws SQLException {
        List<PendingTrade> out = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("""
                SELECT t.trade_id, i.symbol, t.price_paise, t.quantity, b.account_id, s.account_id
                FROM trades t
                JOIN orders b ON b.order_id = t.buy_order_id
                JOIN orders s ON s.order_id = t.sell_order_id
                JOIN instruments i ON i.symbol_id = t.symbol_id
                WHERE t.settlement_status = 'PENDING'
                ORDER BY t.trade_id
                LIMIT ?
                FOR UPDATE OF t SKIP LOCKED""")) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new PendingTrade(rs.getLong(1), rs.getString(2), rs.getLong(3), rs.getLong(4),
                            rs.getLong(5), rs.getLong(6)));
                }
            }
        }
        return out;
    }

    private static void markSettled(Connection c, List<PendingTrade> batch) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "UPDATE trades SET settlement_status = 'SETTLED', settled_at = CURRENT_TIMESTAMP(6) WHERE trade_id = ?")) {
            for (PendingTrade t : batch) {
                ps.setLong(1, t.tradeId());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    public long settledCount() {
        return settled.get();
    }

    /** Background workers that keep settling until closed. */
    public AutoCloseable startWorkers(int workers, int batchSize) {
        List<Thread> threads = new ArrayList<>();
        java.util.concurrent.atomic.AtomicBoolean running = new java.util.concurrent.atomic.AtomicBoolean(true);
        for (int i = 0; i < workers; i++) {
            Thread t = new Thread(() -> {
                while (running.get()) {
                    try {
                        if (settleNextBatch(batchSize) == 0) Thread.sleep(20);
                    } catch (InterruptedException e) {
                        return;
                    } catch (Exception e) {
                        System.err.println("settlement worker: " + e);
                        try {
                            Thread.sleep(200);
                        } catch (InterruptedException ie) {
                            return;
                        }
                    }
                }
            }, "settlement-" + i);
            t.setDaemon(true);
            t.start();
            threads.add(t);
        }
        return () -> {
            running.set(false);
            for (Thread t : threads) t.join(10_000);
        };
    }
}
