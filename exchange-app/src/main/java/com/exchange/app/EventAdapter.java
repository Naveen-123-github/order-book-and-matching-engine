package com.exchange.app;

import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.EngineEvent;
import com.exchange.core.engine.ExecutionListener;

/**
 * Turns direct engine callbacks back into {@link EngineEvent}s. Used during recovery: events replayed from the
 * journal are fed to the same subscribers as live events (persistence is idempotent, so events MySQL already has
 * are harmless). Events at or below {@code skipThroughSequence} (already persisted, per the watermark) are skipped.
 */
final class EventAdapter implements ExecutionListener {
    private final EventHandler<EngineEvent> target;
    private final long skipThroughSequence;
    private final EngineEvent e = new EngineEvent();
    long forwarded;

    EventAdapter(EventHandler<EngineEvent> target, long skipThroughSequence) {
        this.target = target;
        this.skipThroughSequence = skipThroughSequence;
    }

    private void emit(EngineEvent.Type type, long seq) {
        if (seq <= skipThroughSequence) return;
        e.type = type;
        e.sequence = seq;
        try {
            target.onEvent(e, seq, true);
            forwarded++;
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    @Override
    public void onAccepted(long s, long orderId, long accountId, int symbolId, Side side, long price, long qty) {
        e.orderId = orderId; e.accountId = accountId; e.symbolId = symbolId; e.side = side; e.price = price; e.quantity = qty;
        emit(EngineEvent.Type.ACCEPTED, s);
    }

    @Override
    public void onRejected(long s, long orderId, int symbolId, RejectReason reason) {
        e.orderId = orderId; e.symbolId = symbolId; e.rejectReason = reason;
        emit(EngineEvent.Type.REJECTED, s);
    }

    @Override
    public void onTrade(long s, long tradeId, int symbolId, long price, long qty, Side aggressor, long buyOrderId,
                        long buyAccountId, long sellOrderId, long sellAccountId, long buyRemaining, long sellRemaining) {
        e.tradeId = tradeId; e.symbolId = symbolId; e.price = price; e.quantity = qty; e.aggressorSide = aggressor;
        e.buyOrderId = buyOrderId; e.buyAccountId = buyAccountId; e.sellOrderId = sellOrderId;
        e.sellAccountId = sellAccountId; e.buyRemaining = buyRemaining; e.sellRemaining = sellRemaining;
        emit(EngineEvent.Type.TRADE, s);
    }

    @Override
    public void onCanceled(long s, long orderId, int symbolId, long qty, CancelReason reason) {
        e.orderId = orderId; e.symbolId = symbolId; e.quantity = qty; e.cancelReason = reason;
        emit(EngineEvent.Type.CANCELED, s);
    }

    @Override
    public void onModified(long s, long orderId, int symbolId, long price, long remaining) {
        e.orderId = orderId; e.symbolId = symbolId; e.price = price; e.quantity = remaining;
        emit(EngineEvent.Type.MODIFIED, s);
    }
}
