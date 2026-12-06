package com.exchange.core.concurrent;

@FunctionalInterface
public interface EventHandler<T> {
    /**
     * @param endOfBatch true for the last event currently available. Consumers use it to amortise
     *                   expensive work (fsync, network flush) over a whole batch: "group commit".
     */
    void onEvent(T event, long sequence, boolean endOfBatch) throws Exception;
}
