package com.exchange.core.domain;

/**
 * One input to the matching engine. Mutable on purpose: instances live in ring-buffer slots and are
 * reused, so the hot path allocates nothing. Never keep a reference to a Command after handling it.
 *
 * <p>Prices are integer ticks (e.g. paise), never floating point: 0.1 + 0.2 != 0.3 in binary floating
 * point, and an exchange cannot round money differently on different machines.
 */
public final class Command {
    public CommandType type;
    /** Sequence number assigned by the sequencer (journal). Gives replay a total order. */
    public long sequence;
    public long orderId;
    public long accountId;
    public int symbolId;
    public Side side;
    public OrderType orderType;
    public long price;
    public long quantity;
    /** Wall-clock nanos when the command entered the system, for latency measurement only. Not used by matching. */
    public long ingressNanos;

    public Command newOrder(long orderId, long accountId, int symbolId, Side side, OrderType orderType,
                            long price, long quantity) {
        this.type = CommandType.NEW_ORDER;
        this.orderId = orderId;
        this.accountId = accountId;
        this.symbolId = symbolId;
        this.side = side;
        this.orderType = orderType;
        this.price = price;
        this.quantity = quantity;
        return this;
    }

    public Command cancel(long orderId, int symbolId) {
        this.type = CommandType.CANCEL_ORDER;
        this.orderId = orderId;
        this.symbolId = symbolId;
        this.accountId = 0;
        this.side = null;
        this.orderType = null;
        this.price = 0;
        this.quantity = 0;
        return this;
    }

    public Command modify(long orderId, int symbolId, long newPrice, long newQuantity) {
        this.type = CommandType.MODIFY_ORDER;
        this.orderId = orderId;
        this.symbolId = symbolId;
        this.price = newPrice;
        this.quantity = newQuantity;
        this.accountId = 0;
        this.side = null;
        this.orderType = null;
        return this;
    }

    public Command snapshot() {
        this.type = CommandType.SNAPSHOT;
        this.orderId = 0;
        this.symbolId = -1;
        return this;
    }

    public Command withSeq(long sequence) {
        this.sequence = sequence;
        return this;
    }

    public void copyFrom(Command o) {
        type = o.type;
        sequence = o.sequence;
        orderId = o.orderId;
        accountId = o.accountId;
        symbolId = o.symbolId;
        side = o.side;
        orderType = o.orderType;
        price = o.price;
        quantity = o.quantity;
        ingressNanos = o.ingressNanos;
    }

    @Override
    public String toString() {
        return switch (type) {
            case NEW_ORDER -> "NEW{seq=" + sequence + ", id=" + orderId + ", acct=" + accountId + ", sym=" + symbolId
                    + ", " + side + " " + orderType + " " + quantity + "@" + price + "}";
            case CANCEL_ORDER -> "CANCEL{seq=" + sequence + ", id=" + orderId + ", sym=" + symbolId + "}";
            case MODIFY_ORDER -> "MODIFY{seq=" + sequence + ", id=" + orderId + ", sym=" + symbolId
                    + ", " + quantity + "@" + price + "}";
            case SNAPSHOT -> "SNAPSHOT";
        };
    }
}
