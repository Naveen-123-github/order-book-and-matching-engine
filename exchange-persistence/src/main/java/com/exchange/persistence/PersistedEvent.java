package com.exchange.persistence;

import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.EngineEvent;

/** Immutable copy of an {@link EngineEvent}: ring-buffer slots are reused, so we must copy before queueing. */
public record PersistedEvent(EngineEvent.Type type, long sequence, long orderId, long accountId, int symbolId,
                             Side side, long price, long quantity, long tradeId, Side aggressorSide,
                             long buyOrderId, long sellOrderId, long buyRemaining, long sellRemaining,
                             RejectReason rejectReason, CancelReason cancelReason) {

    public static PersistedEvent of(EngineEvent e) {
        return new PersistedEvent(e.type, e.sequence, e.orderId, e.accountId, e.symbolId, e.side, e.price, e.quantity,
                e.tradeId, e.aggressorSide, e.buyOrderId, e.sellOrderId, e.buyRemaining, e.sellRemaining,
                e.rejectReason, e.cancelReason);
    }
}
