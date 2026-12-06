package com.exchange.persistence.demo;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Reproduces isolation anomalies on purpose, then fixes them. Two threads are forced into the worst
 * interleaving with a {@link CyclicBarrier}, so the outcome is deterministic, not "sometimes".
 *
 * <p>Uses its own scratch table {@code demo_wallets} so it never touches real balances.
 */
public final class IsolationDemo {
    private final DataSource ds;

    public IsolationDemo(DataSource ds) {
        this.ds = ds;
    }

    public enum WithdrawStrategy {
        /** SELECT balance; check in Java; UPDATE SET balance = computed. The bug. */
        READ_MODIFY_WRITE,
        /** SELECT ... FOR UPDATE: the second reader waits for the first transaction (pessimistic locking). */
        SELECT_FOR_UPDATE,
        /** UPDATE ... WHERE version = read version; 0 rows updated means someone else won (optimistic locking). */
        OPTIMISTIC_VERSION,
        /** UPDATE ... SET balance = balance - x WHERE balance >= x: check and change in one atomic statement. */
        CONDITIONAL_UPDATE
    }

    public record Outcome(int successfulWithdrawals, long finalBalance) {
        public boolean doubleSpent(long start, long amount) {
            return successfulWithdrawals * amount > start;
        }
    }

    public void reset(long balance) throws SQLException {
        try (Connection c = ds.getConnection(); var st = c.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS demo_wallets (id INT PRIMARY KEY, balance BIGINT NOT NULL, "
                    + "version BIGINT NOT NULL DEFAULT 0) ENGINE=InnoDB");
            st.execute("REPLACE INTO demo_wallets (id, balance, version) VALUES (1, " + balance + ", 0)");
        }
    }

    /**
     * Two concurrent withdrawals of {@code amount} from a wallet holding {@code start}, where only one should
     * succeed (amount > start / 2). Both threads read before either writes.
     */
    public Outcome concurrentWithdrawals(WithdrawStrategy strategy, int isolation, long start, long amount)
            throws Exception {
        reset(start);
        CyclicBarrier bothHaveRead = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> a = pool.submit(() -> withdraw(strategy, isolation, amount, bothHaveRead));
            Future<Boolean> b = pool.submit(() -> withdraw(strategy, isolation, amount, bothHaveRead));
            int ok = (a.get() ? 1 : 0) + (b.get() ? 1 : 0);
            return new Outcome(ok, balance());
        } finally {
            pool.shutdownNow();
        }
    }

    private boolean withdraw(WithdrawStrategy strategy, int isolation, long amount, CyclicBarrier barrier)
            throws Exception {
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            c.setTransactionIsolation(isolation);
            c.createStatement().execute("SET SESSION innodb_lock_wait_timeout = 5");
            try {
                boolean ok = switch (strategy) {
                    case READ_MODIFY_WRITE -> {
                        long bal = read(c, "SELECT balance, version FROM demo_wallets WHERE id = 1")[0];
                        barrier.await(); // both transactions have now read the same balance
                        if (bal < amount) yield false;
                        exec(c, "UPDATE demo_wallets SET balance = ? WHERE id = 1", bal - amount);
                        yield true;
                    }
                    case SELECT_FOR_UPDATE -> {
                        // the barrier cannot sit between read and write here: the second FOR UPDATE blocks until
                        // the first commits. That blocking IS the fix.
                        long bal = read(c, "SELECT balance, version FROM demo_wallets WHERE id = 1 FOR UPDATE")[0];
                        if (bal < amount) yield false;
                        exec(c, "UPDATE demo_wallets SET balance = ? WHERE id = 1", bal - amount);
                        yield true;
                    }
                    case OPTIMISTIC_VERSION -> {
                        long[] row = read(c, "SELECT balance, version FROM demo_wallets WHERE id = 1");
                        barrier.await();
                        if (row[0] < amount) yield false;
                        int n = exec(c, "UPDATE demo_wallets SET balance = ?, version = version + 1 "
                                + "WHERE id = 1 AND version = ?", row[0] - amount, row[1]);
                        yield n == 1; // 0 rows: the version moved, we lost; a real client would re-read and retry
                    }
                    case CONDITIONAL_UPDATE -> {
                        barrier.await();
                        yield exec(c, "UPDATE demo_wallets SET balance = balance - ? WHERE id = 1 AND balance >= ?",
                                amount, amount) == 1;
                    }
                };
                c.commit();
                return ok;
            } catch (Exception e) {
                c.rollback();
                throw e;
            }
        }
    }

    /**
     * Non-repeatable read: T1 reads the balance twice; T2 commits a change in between.
     *
     * @return {first read, second read} as seen by T1
     */
    public long[] readTwiceWhileAnotherTransactionCommits(int isolation) throws Exception {
        reset(100);
        try (Connection t1 = ds.getConnection(); Connection t2 = ds.getConnection()) {
            t1.setAutoCommit(false);
            t1.setTransactionIsolation(isolation);
            long first = read(t1, "SELECT balance, version FROM demo_wallets WHERE id = 1")[0];
            t2.setAutoCommit(true);
            exec(t2, "UPDATE demo_wallets SET balance = 40 WHERE id = 1");
            long second = read(t1, "SELECT balance, version FROM demo_wallets WHERE id = 1")[0];
            t1.commit();
            return new long[]{first, second};
        }
    }

    private long balance() throws SQLException {
        try (Connection c = ds.getConnection()) {
            return read(c, "SELECT balance, version FROM demo_wallets WHERE id = 1")[0];
        }
    }

    private static long[] read(Connection c, String sql) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return new long[]{rs.getLong(1), rs.getLong(2)};
        }
    }

    private static int exec(Connection c, String sql, long... params) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) ps.setLong(i + 1, params[i]);
            return ps.executeUpdate();
        }
    }
}
