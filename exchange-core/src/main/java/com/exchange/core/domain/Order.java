package com.exchange.core.domain;

import com.exchange.core.book.PriceLevel;

/**
 * A resting order. It is also a node of an intrusive doubly linked list (prev/next) inside its
 * {@link PriceLevel}: there is no separate list-node object, so removing an order we already hold
 * is O(1) and costs no allocation. Instances are recycled through {@code OrderPool}.
 */
public final class Order {
    public long orderId;
    public long accountId;
    public int symbolId;
    public Side side;
    public OrderType type;
    public long price;
    public long quantity;
    public long remaining;
    /** Engine sequence at which the order got its current queue position (time priority). */
    public long priorityTime;

    // intrusive list links, owned by PriceLevel
    public Order prev;
    public Order next;
    public PriceLevel level;

    public long filled() {
        return quantity - remaining;
    }

    public void clear() {
        orderId = 0;
        accountId = 0;
        symbolId = 0;
        side = null;
        type = null;
        price = 0;
        quantity = 0;
        remaining = 0;
        priorityTime = 0;
        prev = null;
        next = null;
        level = null;
    }

    @Override
    public String toString() {
        return "Order{" + orderId + " " + side + " " + remaining + "/" + quantity + "@" + price + " acct=" + accountId + "}";
    }
}
