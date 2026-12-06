package com.exchange.core.engine;

import com.exchange.core.concurrent.SpscRingBuffer;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;

import java.util.function.BooleanSupplier;

/**
 * Copies engine events into the output ring buffer. Events are claimed during a batch but only published
 * when {@link #publishPending()} is called, which the engine thread does after the journal commit:
 * nobody downstream (clients, the database) can see the result of a command that is not yet durable.
 */
public final class OutputPublisher implements ExecutionListener {
    private final SpscRingBuffer<EngineEvent> ring;
    private final WaitStrategy waitStrategy;
    private final Runnable commitBeforeBlocking;
    private final BooleanSupplier running;
    private long lastClaimed = -1;
    private long lastPublished = -1;
    long currentIngressNanos;

    /**
     * @param commitBeforeBlocking called when the ring is full: commit the journal so we can publish what we
     *                             hold and let the consumer free some slots
     */
    public OutputPublisher(SpscRingBuffer<EngineEvent> ring, WaitStrategy waitStrategy, Runnable commitBeforeBlocking,
                           BooleanSupplier running) {
        this.ring = ring;
        this.waitStrategy = waitStrategy;
        this.commitBeforeBlocking = commitBeforeBlocking;
        this.running = running;
    }

    private EngineEvent claim(EngineEvent.Type type, long sequence) {
        long seq = ring.tryClaim();
        if (seq < 0) {
            commitBeforeBlocking.run();
            int idle = 0;
            while ((seq = ring.tryClaim()) < 0) {
                if (!running.getAsBoolean()) throw new IllegalStateException("output consumer stopped");
                idle = waitStrategy.idle(idle); // backpressure: the engine slows down to the consumer's speed
            }
        }
        lastClaimed = seq;
        EngineEvent e = ring.get(seq);
        e.type = type;
        e.sequence = sequence;
        e.ingressNanos = currentIngressNanos;
        return e;
    }

    public void publishPending() {
        if (lastClaimed > lastPublished) {
            ring.publish(lastClaimed);
            lastPublished = lastClaimed;
        }
    }

    @Override
    public void onAccepted(long s, long orderId, long accountId, int symbolId, Side side, long price, long qty) {
        EngineEvent e = claim(EngineEvent.Type.ACCEPTED, s);
        e.orderId = orderId; e.accountId = accountId; e.symbolId = symbolId; e.side = side; e.price = price;
        e.quantity = qty;
    }

    @Override
    public void onRejected(long s, long orderId, int symbolId, RejectReason reason) {
        EngineEvent e = claim(EngineEvent.Type.REJECTED, s);
        e.orderId = orderId; e.symbolId = symbolId; e.rejectReason = reason;
    }

    @Override
    public void onTrade(long s, long tradeId, int symbolId, long price, long qty, Side aggressor, long buyOrderId,
                        long buyAccountId, long sellOrderId, long sellAccountId, long buyRemaining, long sellRemaining) {
        EngineEvent e = claim(EngineEvent.Type.TRADE, s);
        e.tradeId = tradeId; e.symbolId = symbolId; e.price = price; e.quantity = qty; e.aggressorSide = aggressor;
        e.buyOrderId = buyOrderId; e.buyAccountId = buyAccountId; e.sellOrderId = sellOrderId;
        e.sellAccountId = sellAccountId; e.buyRemaining = buyRemaining; e.sellRemaining = sellRemaining;
        e.orderId = aggressor == Side.BUY ? buyOrderId : sellOrderId;
    }

    @Override
    public void onCanceled(long s, long orderId, int symbolId, long qty, CancelReason reason) {
        EngineEvent e = claim(EngineEvent.Type.CANCELED, s);
        e.orderId = orderId; e.symbolId = symbolId; e.quantity = qty; e.cancelReason = reason;
    }

    @Override
    public void onModified(long s, long orderId, int symbolId, long price, long remaining) {
        EngineEvent e = claim(EngineEvent.Type.MODIFIED, s);
        e.orderId = orderId; e.symbolId = symbolId; e.price = price; e.quantity = remaining;
    }
}
