package com.exchange.core.concurrent;

/**
 * Bounded queue of preallocated, reusable event objects (the Disruptor pattern). A producer does
 * <pre>
 *   long seq = ring.tryClaim();      // -1 if full
 *   T e = ring.get(seq);  fill e;    // write into the slot, no allocation
 *   ring.publish(seq);               // make it visible to the consumer
 * </pre>
 * and the single consumer calls {@link #drain}. This is the classic bounded-buffer producer-consumer
 * problem, solved without locks or condition variables.
 */
public interface RingBuffer<T> {

    /** @return a sequence number for the next free slot, or -1 if the buffer is full (backpressure). */
    long tryClaim();

    T get(long sequence);

    void publish(long sequence);

    /**
     * Consume up to {@code limit} published events on the calling (single consumer) thread.
     *
     * @return the number consumed, 0 if none were available
     */
    int drain(EventHandler<T> handler, int limit) throws Exception;

    int capacity();

    /** Approximate number of published but not yet consumed events. */
    long size();
}
