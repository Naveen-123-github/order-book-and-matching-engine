package com.exchange.core.engine;

import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;

/** One engine output, stored in a reusable ring-buffer slot. Copy what you need; do not keep the object. */
public final class EngineEvent {
    public enum Type { ACCEPTED, REJECTED, TRADE, CANCELED, MODIFIED }

    public Type type;
    public long sequence;
    public long orderId;
    public long accountId;
    public int symbolId;
    public Side side;
    public long price;
    public long quantity;
    // trades
    public long tradeId;
    public Side aggressorSide;
    public long buyOrderId;
    public long buyAccountId;
    public long sellOrderId;
    public long sellAccountId;
    public long buyRemaining;
    public long sellRemaining;
    public RejectReason rejectReason;
    public CancelReason cancelReason;
    /** System.nanoTime() when the command that caused this event entered the system. */
    public long ingressNanos;

    public void copyFrom(EngineEvent o) {
        type = o.type; sequence = o.sequence; orderId = o.orderId; accountId = o.accountId; symbolId = o.symbolId;
        side = o.side; price = o.price; quantity = o.quantity; tradeId = o.tradeId; aggressorSide = o.aggressorSide;
        buyOrderId = o.buyOrderId; buyAccountId = o.buyAccountId; sellOrderId = o.sellOrderId;
        sellAccountId = o.sellAccountId; buyRemaining = o.buyRemaining; sellRemaining = o.sellRemaining;
        rejectReason = o.rejectReason; cancelReason = o.cancelReason; ingressNanos = o.ingressNanos;
    }

    @Override
    public String toString() {
        return switch (type) {
            case ACCEPTED -> "ACCEPTED{id=" + orderId + " " + side + " " + quantity + "@" + price + "}";
            case REJECTED -> "REJECTED{id=" + orderId + " " + rejectReason + "}";
            case TRADE -> "TRADE{" + tradeId + " " + quantity + "@" + price + " buy=" + buyOrderId + " sell=" + sellOrderId + "}";
            case CANCELED -> "CANCELED{id=" + orderId + " qty=" + quantity + " " + cancelReason + "}";
            case MODIFIED -> "MODIFIED{id=" + orderId + " " + quantity + "@" + price + "}";
        };
    }
}
