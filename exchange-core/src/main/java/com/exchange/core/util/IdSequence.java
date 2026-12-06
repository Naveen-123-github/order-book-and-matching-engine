package com.exchange.core.util;

/** Monotonic id counter owned by one thread. Part of engine state, so it is saved in snapshots. */
public final class IdSequence {
    private long last;

    public IdSequence(long last) {
        this.last = last;
    }

    public long next() {
        return ++last;
    }

    public long last() {
        return last;
    }

    public void reset(long last) {
        this.last = last;
    }
}
