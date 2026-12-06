package com.exchange.persistence;

import java.sql.SQLException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Retries a transaction that InnoDB aborted because of a deadlock (error 1213, SQLSTATE 40001) or a lock
 * wait timeout (1205). InnoDB detects a deadlock by finding a cycle in its wait-for graph and rolls back the
 * cheapest transaction (the "victim"); the right reaction is to run the whole transaction again. Exponential
 * backoff with jitter keeps two victims from colliding again in lockstep.
 */
public final class Retry {
    public static final int ER_LOCK_DEADLOCK = 1213;
    public static final int ER_LOCK_WAIT_TIMEOUT = 1205;

    @FunctionalInterface
    public interface Tx<T> {
        T run() throws SQLException;
    }

    private static final java.util.concurrent.atomic.AtomicLong RETRIES = new java.util.concurrent.atomic.AtomicLong();

    private Retry() {
    }

    public static boolean isRetryable(SQLException e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof SQLException s && (s.getErrorCode() == ER_LOCK_DEADLOCK
                    || s.getErrorCode() == ER_LOCK_WAIT_TIMEOUT || "40001".equals(s.getSQLState()))) {
                return true;
            }
        }
        return false;
    }

    public static <T> T withRetry(int maxAttempts, Tx<T> tx) throws SQLException {
        for (int attempt = 1; ; attempt++) {
            try {
                return tx.run();
            } catch (SQLException e) {
                if (!isRetryable(e) || attempt >= maxAttempts) throw e;
                RETRIES.incrementAndGet();
                long backoffMs = Math.min(200, (1L << attempt)) + ThreadLocalRandom.current().nextInt(5);
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    /** Total retries performed in this JVM (exported as a metric). */
    public static long totalRetries() {
        return RETRIES.get();
    }
}
