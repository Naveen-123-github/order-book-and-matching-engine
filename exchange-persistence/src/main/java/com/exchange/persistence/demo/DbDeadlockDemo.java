package com.exchange.persistence.demo;

import com.exchange.persistence.Retry;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * An InnoDB deadlock on demand. Trade 1 has A buying from B, trade 2 has B buying from A. A naive settlement
 * locks "buyer first, then seller":
 * <pre>
 *   T1: lock A ......... wait for B
 *   T2: lock B ......... wait for A      -> cycle in the wait-for graph
 * </pre>
 * InnoDB's deadlock detector finds the cycle immediately and rolls one transaction back with error 1213.
 * Locking in a global order (lowest account id first) makes both transactions start with A, so the second
 * simply waits for the first: no cycle, no deadlock.
 */
public final class DbDeadlockDemo {
    private final DataSource ds;

    public DbDeadlockDemo(DataSource ds) {
        this.ds = ds;
    }

    public record Outcome(int committed, int deadlockVictims) {
    }

    public void reset() throws SQLException {
        try (Connection c = ds.getConnection(); var st = c.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS demo_accounts (id INT PRIMARY KEY, cash BIGINT NOT NULL) ENGINE=InnoDB");
            st.execute("REPLACE INTO demo_accounts VALUES (1, 1000), (2, 1000)");
        }
    }

    /** Runs the two opposite trades at the same time. */
    public Outcome run(boolean orderedLocking) throws Exception {
        reset();
        CyclicBarrier firstLockTaken = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> t1 = pool.submit(() -> settle(1, 2, 100, orderedLocking, firstLockTaken));
            Future<Boolean> t2 = pool.submit(() -> settle(2, 1, 100, orderedLocking, firstLockTaken));
            int committed = 0, victims = 0;
            for (Future<Boolean> f : new Future[]{t1, t2}) {
                if (f.get(30, TimeUnit.SECONDS)) committed++; else victims++;
            }
            return new Outcome(committed, victims);
        } finally {
            pool.shutdownNow();
        }
    }

    /** @return true if committed, false if chosen as the deadlock victim */
    private boolean settle(int buyer, int seller, long amount, boolean ordered, CyclicBarrier barrier) throws Exception {
        int first = ordered ? Math.min(buyer, seller) : buyer;
        int second = ordered ? Math.max(buyer, seller) : seller;
        try (Connection c = ds.getConnection()) {
            c.setAutoCommit(false);
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            try {
                lock(c, first);
                if (!ordered) {
                    barrier.await(10, TimeUnit.SECONDS); // both hold their first lock: the trap is set
                } else {
                    try {
                        // with ordering the second thread is blocked on its FIRST lock, so it never reaches the
                        // barrier; time out instead of waiting forever
                        barrier.await(300, TimeUnit.MILLISECONDS);
                    } catch (java.util.concurrent.TimeoutException | java.util.concurrent.BrokenBarrierException ignored) {
                        // expected
                    }
                }
                lock(c, second);
                update(c, buyer, -amount);
                update(c, seller, amount);
                c.commit();
                return true;
            } catch (SQLException e) {
                c.rollback();
                if (e.getErrorCode() == Retry.ER_LOCK_DEADLOCK) return false;
                throw e;
            }
        }
    }

    private static void lock(Connection c, int id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT cash FROM demo_accounts WHERE id = ? FOR UPDATE")) {
            ps.setInt(1, id);
            ps.executeQuery().close();
        }
    }

    private static void update(Connection c, int id, long delta) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE demo_accounts SET cash = cash + ? WHERE id = ?")) {
            ps.setLong(1, delta);
            ps.setInt(2, id);
            ps.executeUpdate();
        }
    }

    /** The text InnoDB keeps about the most recent deadlock (needs the PROCESS privilege). */
    public String latestDeadlockReport() throws SQLException {
        try (Connection c = ds.getConnection(); var rs = c.createStatement().executeQuery("SHOW ENGINE INNODB STATUS")) {
            if (!rs.next()) return "";
            String status = rs.getString("Status");
            int start = status.indexOf("LATEST DETECTED DEADLOCK");
            if (start < 0) return "(no deadlock recorded)";
            int end = status.indexOf("------------\nTRANSACTIONS", start);
            return status.substring(start, end > 0 ? end : Math.min(status.length(), start + 3000));
        }
    }
}
