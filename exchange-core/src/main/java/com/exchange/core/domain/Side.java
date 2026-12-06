package com.exchange.core.domain;

public enum Side {
    BUY, SELL;

    public Side opposite() {
        return this == BUY ? SELL : BUY;
    }

    private static final Side[] VALUES = values();

    public static Side of(int ordinal) {
        return VALUES[ordinal];
    }
}
