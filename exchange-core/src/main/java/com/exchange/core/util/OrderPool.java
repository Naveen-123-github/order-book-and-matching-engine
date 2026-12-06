package com.exchange.core.util;

import com.exchange.core.domain.Order;

/**
 * Free list of {@link Order} objects. Orders are created once up front and recycled, so in steady state the
 * matching thread allocates nothing and gives the garbage collector nothing to do.
 *
 * <p>This is the same idea as a slab allocator in an OS kernel: fixed-size objects, preallocated, handed
 * out and returned in O(1) from a stack. If the pool runs dry it falls back to {@code new} and counts it.
 */
public final class OrderPool {
    private final Order[] free;
    private int top;
    private long allocations;

    /** @param capacity number of orders to preallocate; 0 disables pooling (every acquire allocates). */
    public OrderPool(int capacity) {
        free = new Order[capacity];
        for (int i = 0; i < capacity; i++) {
            free[i] = new Order();
        }
        top = capacity;
    }

    public Order acquire() {
        if (top > 0) {
            Order o = free[--top];
            free[top] = null;
            return o;
        }
        allocations++;
        return new Order();
    }

    public void release(Order order) {
        order.clear();
        if (top < free.length) {
            free[top++] = order;
        }
    }

    public int available() {
        return top;
    }

    /** Orders that had to be created with {@code new} because the pool was empty. */
    public long allocationsOnEmpty() {
        return allocations;
    }
}
