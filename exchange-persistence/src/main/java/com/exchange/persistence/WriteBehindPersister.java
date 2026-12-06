package com.exchange.persistence;

import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.domain.CancelReason;
import com.exchange.core.engine.EngineEvent;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Writes engine events to MySQL <b>behind</b> the engine: the engine never waits for the database.
 *
 * <pre>
 *  dispatcher thread --put--> bounded queue --drain batch--> writer thread --one transaction--> MySQL
 * </pre>
 *
 * <ul>
 *   <li><b>Batching</b>: up to {@code maxBatch} events per transaction, as multi-row statements. One commit (one
 *       redo-log flush) per batch instead of per event: group commit again, this time inside InnoDB.</li>
 *   <li><b>Coalescing</b>: an order that is accepted, partly filled and filled within one batch is written once,
 *       with its final state.</li>
 *   <li><b>Idempotency</b>: trade and rejection inserts are INSERT IGNORE on deterministic keys, and order rows
 *       only accept state from an event at least as new as the one they hold ({@code last_seq}). Replaying
 *       events after a crash therefore converges on the same rows.</li>
 *   <li><b>Backpressure</b>: the queue is bounded. If MySQL is slow for long enough to fill it, {@code put}
 *       blocks the dispatcher, the output ring fills, and the engine slows down. Memory never grows without
 *       bound; nothing is silently dropped.</li>
 *   <li><b>Poison events</b>: if a batch fails with a non-transient error it is retried one event at a time and
 *       the failing event goes to {@code dead_letters}, so one bad event cannot stop the stream.</li>
 * </ul>
 */
public final class WriteBehindPersister implements EventHandler<EngineEvent>, AutoCloseable {
    private final DataSource ds;
    private final BlockingQueue<PersistedEvent> queue;
    private final int maxBatch;
    private final Thread writer;
    private volatile boolean running = true;
    private final AtomicLong persistedSequence = new AtomicLong();
    private final AtomicLong durableWatermark = new AtomicLong();
    private final AtomicLong eventsWritten = new AtomicLong();
    private final AtomicLong batchesWritten = new AtomicLong();
    private final AtomicLong deadLetters = new AtomicLong();
    private volatile long lastBatchMicros;

    public WriteBehindPersister(DataSource ds, int queueCapacity, int maxBatch) {
        this.ds = ds;
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.maxBatch = maxBatch;
        this.writer = new Thread(this::run, "db-writer");
        this.writer.setDaemon(true);
    }

    public WriteBehindPersister start() {
        writer.start();
        return this;
    }

    /** Dispatcher thread. */
    @Override
    public void onEvent(EngineEvent event, long sequence, boolean endOfBatch) throws InterruptedException {
        queue.put(PersistedEvent.of(event));
    }

    private void run() {
        List<PersistedEvent> batch = new ArrayList<>(maxBatch);
        while (running || !queue.isEmpty()) {
            try {
                PersistedEvent first = queue.poll(50, TimeUnit.MILLISECONDS);
                if (first == null) continue;
                batch.add(first);
                queue.drainTo(batch, maxBatch - 1);
                long t0 = System.nanoTime();
                write(batch);
                lastBatchMicros = (System.nanoTime() - t0) / 1_000;
                batch.clear();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                System.err.println("db-writer: giving up on batch after retries: " + e);
                batch.clear();
            }
        }
    }

    private void write(List<PersistedEvent> batch) throws SQLException {
        try {
            Retry.withRetry(10, () -> Jdbc.inTransaction(ds, Connection.TRANSACTION_READ_COMMITTED, c -> {
                apply(c, batch);
                return null;
            }));
            eventsWritten.addAndGet(batch.size());
            batchesWritten.incrementAndGet();
            persistedSequence.set(batch.get(batch.size() - 1).sequence());
            durableWatermark.set(batch.get(batch.size() - 1).sequence() - 1);
        } catch (SQLException e) {
            if (Retry.isRetryable(e)) throw e;
            // isolate the poison event(s)
            for (PersistedEvent ev : batch) {
                try {
                    Jdbc.inTransaction(ds, Connection.TRANSACTION_READ_COMMITTED, c -> {
                        apply(c, List.of(ev));
                        return null;
                    });
                    eventsWritten.incrementAndGet();
                } catch (SQLException single) {
                    deadLetter(ev, single);
                }
            }
            batchesWritten.incrementAndGet();
            persistedSequence.set(batch.get(batch.size() - 1).sequence());
            durableWatermark.set(batch.get(batch.size() - 1).sequence() - 1);
        }
    }

    /** Final state of one order within a batch. */
    private static final class OrderRow {
        boolean insert;
        long accountId;
        int symbolId;
        String side;
        long originalQuantity;
        long acceptedSeq;
        Long price;
        long open;
        String status;
        long lastSeq;
    }

    static void apply(Connection c, List<PersistedEvent> batch) throws SQLException {
        Map<Long, OrderRow> orders = new LinkedHashMap<>();
        List<PersistedEvent> trades = new ArrayList<>();
        List<PersistedEvent> rejections = new ArrayList<>();
        long maxSeq = 0;
        for (PersistedEvent e : batch) {
            maxSeq = Math.max(maxSeq, e.sequence());
            switch (e.type()) {
                case ACCEPTED -> {
                    OrderRow r = orders.computeIfAbsent(e.orderId(), k -> new OrderRow());
                    if (!r.insert) {
                        r.insert = true;
                        r.accountId = e.accountId();
                        r.symbolId = e.symbolId();
                        r.side = e.side().name();
                        r.originalQuantity = e.quantity();
                        r.acceptedSeq = e.sequence();
                    }
                    r.price = e.price();
                    r.open = e.quantity();
                    r.status = "OPEN";
                    r.lastSeq = e.sequence();
                }
                case TRADE -> {
                    trades.add(e);
                    fill(orders, e.buyOrderId(), e.buyRemaining(), e.sequence());
                    fill(orders, e.sellOrderId(), e.sellRemaining(), e.sequence());
                }
                case CANCELED -> {
                    if (e.cancelReason() == CancelReason.REPLACED) break; // an ACCEPTED for the new version follows
                    OrderRow r = orders.computeIfAbsent(e.orderId(), k -> new OrderRow());
                    r.open = 0;
                    r.status = "CANCELED";
                    r.lastSeq = e.sequence();
                }
                case MODIFIED -> {
                    OrderRow r = orders.computeIfAbsent(e.orderId(), k -> new OrderRow());
                    r.open = e.quantity();
                    r.price = e.price();
                    r.status = r.status == null ? "OPEN" : r.status;
                    r.lastSeq = e.sequence();
                }
                case REJECTED -> rejections.add(e);
            }
        }

        // 1. orders accepted in this batch: insert, or (replay / cancel-replace) update if not older
        try (PreparedStatement up = c.prepareStatement("""
                INSERT INTO orders (order_id, account_id, symbol_id, side, limit_price_paise, original_quantity,
                                    open_quantity, status, accepted_seq, last_seq)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) AS n
                ON DUPLICATE KEY UPDATE
                    limit_price_paise = IF(n.last_seq >= orders.last_seq, n.limit_price_paise, orders.limit_price_paise),
                    open_quantity     = IF(n.last_seq >= orders.last_seq, n.open_quantity, orders.open_quantity),
                    status            = IF(n.last_seq >= orders.last_seq, n.status, orders.status),
                    last_seq          = GREATEST(orders.last_seq, n.last_seq)""");
             PreparedStatement upd = c.prepareStatement("""
                     UPDATE orders SET
                         limit_price_paise = IF(? >= last_seq, COALESCE(?, limit_price_paise), limit_price_paise),
                         open_quantity     = IF(? >= last_seq, ?, open_quantity),
                         status            = IF(? >= last_seq, ?, status),
                         last_seq          = GREATEST(last_seq, ?)
                     WHERE order_id = ?""")) {
            int ups = 0, upds = 0;
            for (Map.Entry<Long, OrderRow> en : orders.entrySet()) {
                OrderRow r = en.getValue();
                if (r.insert) {
                    up.setLong(1, en.getKey());
                    up.setLong(2, r.accountId);
                    up.setInt(3, r.symbolId);
                    up.setString(4, r.side);
                    up.setLong(5, r.price);
                    up.setLong(6, r.originalQuantity);
                    up.setLong(7, r.open);
                    up.setString(8, r.status);
                    up.setLong(9, r.acceptedSeq);
                    up.setLong(10, r.lastSeq);
                    up.addBatch();
                    ups++;
                }
            }
            if (ups > 0) up.executeBatch();

            // 2. rejections, 3. trades: both idempotent inserts; trades need their orders to exist (FK)
            if (!rejections.isEmpty()) {
                try (PreparedStatement rej = c.prepareStatement(
                        "INSERT IGNORE INTO order_rejections (engine_seq, order_id, symbol_id, reason) VALUES (?, ?, ?, ?)")) {
                    for (PersistedEvent e : rejections) {
                        rej.setLong(1, e.sequence());
                        rej.setLong(2, e.orderId());
                        rej.setInt(3, e.symbolId());
                        rej.setString(4, e.rejectReason().name());
                        rej.addBatch();
                    }
                    rej.executeBatch();
                }
            }
            if (!trades.isEmpty()) {
                try (PreparedStatement tr = c.prepareStatement("""
                        INSERT IGNORE INTO trades (trade_id, engine_seq, symbol_id, price_paise, quantity, aggressor_side,
                                                   buy_order_id, sell_order_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""")) {
                    for (PersistedEvent e : trades) {
                        tr.setLong(1, e.tradeId());
                        tr.setLong(2, e.sequence());
                        tr.setInt(3, e.symbolId());
                        tr.setLong(4, e.price());
                        tr.setLong(5, e.quantity());
                        tr.setString(6, e.aggressorSide().name());
                        tr.setLong(7, e.buyOrderId());
                        tr.setLong(8, e.sellOrderId());
                        tr.addBatch();
                    }
                    tr.executeBatch();
                }
            }

            // 4. state changes of orders accepted in an earlier batch
            for (Map.Entry<Long, OrderRow> en : orders.entrySet()) {
                OrderRow r = en.getValue();
                if (!r.insert) {
                    upd.setLong(1, r.lastSeq);
                    if (r.price == null) upd.setNull(2, Types.BIGINT); else upd.setLong(2, r.price);
                    upd.setLong(3, r.lastSeq);
                    upd.setLong(4, r.open);
                    upd.setLong(5, r.lastSeq);
                    upd.setString(6, r.status);
                    upd.setLong(7, r.lastSeq);
                    upd.setLong(8, en.getKey());
                    upd.addBatch();
                    upds++;
                }
            }
            if (upds > 0) upd.executeBatch();
        }

        // The watermark promises "every command up to here is fully stored"; recovery skips replaying those.
        // A batch can end in the middle of a command (one aggressive order = ACCEPTED + several TRADEs, and the
        // queue drain may cut between them), so the last command in the batch may be incomplete: record the one
        // before it. Recovery then re-sends that command, which is harmless because every write is idempotent.
        // (Found by a kill -9 test: recording maxSeq lost the tail of one multi-fill order.)
        try (PreparedStatement wm = c.prepareStatement(
                "UPDATE persistence_watermark SET engine_seq = GREATEST(engine_seq, ?) WHERE id = 1")) {
            wm.setLong(1, maxSeq - 1);
            wm.executeUpdate();
        }
    }

    private static void fill(Map<Long, OrderRow> orders, long orderId, long remaining, long seq) {
        OrderRow r = orders.computeIfAbsent(orderId, k -> new OrderRow());
        r.open = remaining;
        r.status = remaining == 0 ? "FILLED" : "PARTIALLY_FILLED";
        r.lastSeq = seq;
    }

    private void deadLetter(PersistedEvent ev, SQLException error) {
        deadLetters.incrementAndGet();
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement(
                     "INSERT INTO dead_letters (engine_seq, event, error) VALUES (?, ?, ?)")) {
            ps.setLong(1, ev.sequence());
            String s = ev.toString();
            ps.setString(2, s.length() > 512 ? s.substring(0, 512) : s);
            String m = String.valueOf(error.getMessage());
            ps.setString(3, m.length() > 1024 ? m.substring(0, 1024) : m);
            ps.executeUpdate();
        } catch (SQLException e) {
            System.err.println("db-writer: could not even dead-letter " + ev + ": " + e);
        }
    }

    // ------------------------------------------------------------------------------------------ status

    public long persistedSequence() {
        return persistedSequence.get();
    }

    /** Every command up to this sequence is committed in MySQL (what persistence_watermark holds). */
    public long durableWatermark() {
        return durableWatermark.get();
    }

    public long eventsWritten() {
        return eventsWritten.get();
    }

    public long batchesWritten() {
        return batchesWritten.get();
    }

    public long deadLetters() {
        return deadLetters.get();
    }

    public int queueDepth() {
        return queue.size();
    }

    public long lastBatchMicros() {
        return lastBatchMicros;
    }

    /** Wait until everything up to {@code sequence} is in MySQL (tests, shutdown). */
    public void awaitPersisted(long sequence, long timeoutMillis) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (persistedSequence.get() < sequence || !queue.isEmpty()) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("persisted " + persistedSequence.get() + " < " + sequence);
            }
            Thread.sleep(5);
        }
    }

    @Override
    public void close() throws InterruptedException {
        running = false;
        writer.join(30_000);
    }
}
