package com.exchange.core.domain;

/**
 * LIMIT  - trade at the limit price or better, rest the remainder in the book.
 * MARKET - trade immediately at any price, cancel whatever cannot be filled.
 * IOC    - immediate-or-cancel: like LIMIT but never rests.
 * FOK    - fill-or-kill: fill the whole quantity immediately at the limit or better, or do nothing.
 */
public enum OrderType {
    LIMIT, MARKET, IOC, FOK;

    private static final OrderType[] VALUES = values();

    public static OrderType of(int ordinal) {
        return VALUES[ordinal];
    }

    public boolean hasLimitPrice() {
        return this != MARKET;
    }
}
