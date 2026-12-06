package com.exchange.core.domain;

public enum CommandType {
    NEW_ORDER, CANCEL_ORDER, MODIFY_ORDER;

    private static final CommandType[] VALUES = values();

    public static CommandType of(int ordinal) {
        return VALUES[ordinal];
    }
}
