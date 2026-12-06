package com.exchange.core.domain;

public enum CancelReason {
    /** The owner asked for it. */
    USER,
    /** IOC or MARKET order: the part that could not trade immediately. */
    UNFILLED_REMAINDER,
    /** FOK order: not enough liquidity to fill all of it, so none of it traded. */
    FOK_NOT_FILLABLE,
    /** Cancel/replace: the old version of the order was taken out of the book. */
    REPLACED;

    private static final CancelReason[] VALUES = values();

    public static CancelReason of(int ordinal) {
        return VALUES[ordinal];
    }
}
