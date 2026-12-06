package com.exchange.core.domain;

public enum RejectReason {
    INVALID_ORDER_ID,
    INVALID_QUANTITY,
    INVALID_PRICE,
    PRICE_OUT_OF_BAND,
    DUPLICATE_ORDER_ID,
    UNKNOWN_SYMBOL,
    UNKNOWN_ORDER,
    BOOK_FULL;

    private static final RejectReason[] VALUES = values();

    public static RejectReason of(int ordinal) {
        return VALUES[ordinal];
    }
}
