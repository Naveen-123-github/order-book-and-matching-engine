package com.exchange.core.concurrent;

import java.util.function.Supplier;

/**
 * Single-producer single-consumer ring buffer. With exactly one writer per counter no CAS is needed:
 * the producer is the only thread that writes {@code tail}, the consumer the only one that writes
 * {@code head}. Correctness rests on release/acquire ordering:
 *
 * <pre>
 *   producer: slot.fields = ...;  tail.setRelease(seq + 1)     // fields happen-before the new tail
 *   consumer: t = tail.getAcquire();  read slots below t        // sees the fields
 *   consumer: head.setRelease(n)                                // done with those slots
 *   producer: head.getAcquire() before reusing a slot           // never overwrites unread data
 * </pre>
 *
 * Each side also caches the other side's counter and only re-reads it when it looks full/empty, so in
 * the common case neither core touches the other core's cache line.
 *
 * <p>Producers may claim several slots and publish them all at once with one {@link #publish}: publishing
 * sequence n makes every claimed slot up to n visible. The engine uses that to hold back output events
 * until the journal has been fsynced.
 */
public final class SpscRingBuffer<T> implements RingBuffer<T> {
    private final Object[] slots;
    private final int mask;
    private final PaddedSequence head = new PaddedSequence(0); // next sequence to consume
    private final PaddedSequence tail = new PaddedSequence(0); // next sequence to publish
    // producer-local state (only touched by the producer thread)
    private long claimed;      // next sequence to hand out
    private long cachedHead;
    // consumer-local state
    private long cachedTail;

    public SpscRingBuffer(int capacity, Supplier<T> factory) {
        if (Integer.bitCount(capacity) != 1) throw new IllegalArgumentException("capacity must be a power of 2");
        slots = new Object[capacity];
        for (int i = 0; i < capacity; i++) slots[i] = factory.get();
        mask = capacity - 1;
    }

    @Override
    public long tryClaim() {
        long seq = claimed;
        if (seq - cachedHead >= slots.length) {
            cachedHead = head.getAcquire();
            if (seq - cachedHead >= slots.length) {
                return -1;
            }
        }
        claimed = seq + 1;
        return seq;
    }

    @SuppressWarnings("unchecked")
    @Override
    public T get(long sequence) {
        return (T) slots[(int) sequence & mask];
    }

    @Override
    public void publish(long sequence) {
        tail.setRelease(sequence + 1);
    }

    /** Sequences claimed but not yet published (producer thread only). */
    public long unpublished() {
        return claimed - tail.getPlain();
    }

    @Override
    public int drain(EventHandler<T> handler, int limit) throws Exception {
        long h = head.getPlain();
        if (h >= cachedTail) {
            cachedTail = tail.getAcquire();
            if (h >= cachedTail) {
                return 0;
            }
        }
        long end = Math.min(cachedTail, h + limit);
        for (long s = h; s < end; s++) {
            handler.onEvent(get(s), s, s == end - 1);
        }
        head.setRelease(end);
        return (int) (end - h);
    }

    @Override
    public int capacity() {
        return slots.length;
    }

    @Override
    public long size() {
        return tail.getAcquire() - head.getAcquire();
    }
}
