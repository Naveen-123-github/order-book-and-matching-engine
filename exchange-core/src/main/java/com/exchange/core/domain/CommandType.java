package com.exchange.core.domain;

public enum CommandType {
    NEW_ORDER, CANCEL_ORDER, MODIFY_ORDER,
    /** Control message: take a snapshot at this exact point of the stream. Not journaled, no sequence. */
    SNAPSHOT;

    private static final CommandType[] VALUES = values();

    public static CommandType of(int ordinal) {
        return VALUES[ordinal];
    }
}
