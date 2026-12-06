package com.exchange.core.book;

import com.exchange.core.domain.Order;

/**
 * All resting orders at one price on one side, in arrival order (FIFO = time priority).
 * Implemented as an intrusive doubly linked list through {@link Order#prev}/{@link Order#next}:
 * append at the tail, match from the head, and cancel from anywhere in O(1).
 */
public final class PriceLevel {
    long price;
    Order head;
    Order tail;
    long totalQuantity;
    int orderCount;
    /** Only used by {@link ArrayPriceLevels}: is this slot currently part of the book? */
    boolean active;

    PriceLevel(long price) {
        this.price = price;
    }

    public long price() {
        return price;
    }

    public Order head() {
        return head;
    }

    public long totalQuantity() {
        return totalQuantity;
    }

    public int orderCount() {
        return orderCount;
    }

    public boolean isEmpty() {
        return orderCount == 0;
    }

    void append(Order o) {
        o.level = this;
        o.prev = tail;
        o.next = null;
        if (tail == null) {
            head = o;
        } else {
            tail.next = o;
        }
        tail = o;
        totalQuantity += o.remaining;
        orderCount++;
    }

    void remove(Order o) {
        if (o.prev == null) {
            head = o.next;
        } else {
            o.prev.next = o.next;
        }
        if (o.next == null) {
            tail = o.prev;
        } else {
            o.next.prev = o.prev;
        }
        totalQuantity -= o.remaining;
        orderCount--;
        o.prev = null;
        o.next = null;
        o.level = null;
    }

    void reduce(long quantity) {
        totalQuantity -= quantity;
    }

    void reset(long newPrice) {
        price = newPrice;
        head = null;
        tail = null;
        totalQuantity = 0;
        orderCount = 0;
        active = false;
    }
}
