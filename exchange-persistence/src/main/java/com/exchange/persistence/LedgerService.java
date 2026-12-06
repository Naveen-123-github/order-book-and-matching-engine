package com.exchange.persistence;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Double-entry postings. Every call writes one ledger transaction whose entries sum to zero per asset, and
 * updates the cached balances in the same ACID transaction:
 * <ul>
 *   <li><b>Atomicity</b>: entries and balances change together or not at all</li>
 *   <li><b>Consistency</b>: foreign keys, CHECK constraints, and the zero-sum rule</li>
 *   <li><b>Isolation</b>: balance rows are exclusively locked in one global order (account, asset)</li>
 *   <li><b>Durability</b>: InnoDB redo log, flushed at commit</li>
 * </ul>
 */
public final class LedgerService {

    /** One leg of a posting. */
    public record Leg(long accountId, String asset, long amount) {
    }

    private final DataSource ds;

    public LedgerService(DataSource ds) {
        this.ds = ds;
    }

    /** Move cash or shares from the exchange's account (0) to a client account. */
    public void deposit(long accountId, String asset, long amount, String idempotencyKey) throws SQLException {
        Retry.withRetry(5, () -> Jdbc.inTransaction(ds, Connection.TRANSACTION_READ_COMMITTED, c -> {
            post(c, "DEPOSIT", idempotencyKey, null,
                    List.of(new Leg(0, asset, -amount), new Leg(accountId, asset, amount)));
            return null;
        }));
    }

    /** Like {@link #deposit} but returns quietly if this idempotency key was already used (safe on every start). */
    public boolean depositIfAbsent(long accountId, String asset, long amount, String idempotencyKey) throws SQLException {
        return Retry.withRetry(5, () -> Jdbc.inTransaction(ds, Connection.TRANSACTION_READ_COMMITTED, c ->
                post(c, "DEPOSIT", idempotencyKey, null,
                        List.of(new Leg(0, asset, -amount), new Leg(accountId, asset, amount)))));
    }

    /**
     * Write a balanced transaction inside the caller's transaction.
     *
     * @return false if this idempotency key was already posted (nothing written)
     */
    public static boolean post(Connection c, String type, String idempotencyKey, Long tradeId, List<Leg> legs)
            throws SQLException {
        // zero-sum check per asset before touching the database
        legs.stream().collect(java.util.stream.Collectors.groupingBy(Leg::asset,
                java.util.stream.Collectors.summingLong(Leg::amount))).forEach((asset, sum) -> {
            if (sum != 0) throw new IllegalArgumentException("unbalanced posting for " + asset + ": " + sum);
        });

        List<Leg> merged = net(legs);

        long txnId;
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT IGNORE INTO ledger_transactions (txn_type, idempotency_key, trade_id) VALUES (?, ?, ?)",
                Statement.RETURN_GENERATED_KEYS)) {
            ps.setString(1, type);
            ps.setString(2, idempotencyKey);
            if (tradeId == null) ps.setNull(3, java.sql.Types.BIGINT); else ps.setLong(3, tradeId);
            if (ps.executeUpdate() == 0) {
                return false; // already posted: retrying a settlement must not move money twice
            }
            try (ResultSet keys = ps.getGeneratedKeys()) {
                keys.next();
                txnId = keys.getLong(1);
            }
        }

        // Lock balance rows in one global order (account, asset). Two transactions touching the same rows
        // then always queue in the same order, so they can wait for each other but never deadlock.
        List<Leg> ordered = new ArrayList<>(merged);
        ordered.sort(Comparator.comparingLong(Leg::accountId).thenComparing(Leg::asset));
        // Taking the lock: INSERT ... ON DUPLICATE KEY UPDATE takes an EXCLUSIVE lock on the row straight away,
        // creating it if missing. (INSERT IGNORE + SELECT FOR UPDATE would first take a SHARED lock and then
        // upgrade it; two transactions holding S on the same row and both asking for X deadlock.)
        try (PreparedStatement lock = c.prepareStatement(
                "INSERT INTO balances (account_id, asset_code, amount) VALUES (?, ?, 0) "
                        + "ON DUPLICATE KEY UPDATE amount = amount");
             PreparedStatement entry = c.prepareStatement(
                     "INSERT INTO ledger_entries (txn_id, account_id, asset_code, amount) VALUES (?, ?, ?, ?)");
             PreparedStatement update = c.prepareStatement(
                     "UPDATE balances SET amount = amount + ?, version = version + 1 WHERE account_id = ? AND asset_code = ?")) {
            for (Leg leg : ordered) {
                lock.setLong(1, leg.accountId());
                lock.setString(2, leg.asset());
                lock.executeUpdate();
            }
            for (Leg leg : ordered) {
                entry.setLong(1, txnId);
                entry.setLong(2, leg.accountId());
                entry.setString(3, leg.asset());
                entry.setLong(4, leg.amount());
                entry.addBatch();
                update.setLong(1, leg.amount());
                update.setLong(2, leg.accountId());
                update.setString(3, leg.asset());
                update.addBatch();
            }
            entry.executeBatch();
            update.executeBatch();
        }
        return true;
    }

    /** A self-trade puts the same account on both sides: net legs per (account, asset) and drop zeros. */
    public static List<Leg> net(List<Leg> legs) {
        java.util.Map<String, Long> netted = new java.util.TreeMap<>();
        for (Leg leg : legs) netted.merge(leg.accountId() + "|" + leg.asset(), leg.amount(), Long::sum);
        List<Leg> merged = new ArrayList<>();
        netted.forEach((k, v) -> {
            if (v != 0) {
                int bar = k.indexOf('|');
                merged.add(new Leg(Long.parseLong(k.substring(0, bar)), k.substring(bar + 1), v));
            }
        });
        return merged;
    }

    public long balance(long accountId, String asset) throws SQLException {
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT amount FROM balances WHERE account_id = ? AND asset_code = ?")) {
            ps.setLong(1, accountId);
            ps.setString(2, asset);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }
}
