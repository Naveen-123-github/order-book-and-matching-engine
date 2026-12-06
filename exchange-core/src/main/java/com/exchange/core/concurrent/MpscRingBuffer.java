package com.exchange.core.concurrent;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.function.Supplier;

/**
 * Multi-producer single-consumer ring buffer (after Dmitry Vyukov's bounded MPMC queue).
 *
 * <p>Several producers race for the next slot with a CAS on {@code tail}: exactly one wins each sequence,
 * the losers retry with the next one. Nobody ever blocks while holding something, so a descheduled
 * producer cannot stall the others the way a thread holding a mutex can (lock-free progress).
 *
 * <p>Because producers finish filling their slots in any order, a single "published up to" counter is
 * not enough. Each slot carries its own sequence number:
 * <ul>
 *   <li>{@code slotSeq == s}: free for the producer that claims sequence s</li>
 *   <li>{@code slotSeq == s + 1}: filled and published, ready for the consumer</li>
 *   <li>after consuming, the consumer sets it to {@code s + capacity}: free for the next lap</li>
 * </ul>
 */
public final class MpscRingBuffer<T> implements RingBuffer<T> {
    private static final VarHandle SEQ = MethodHandles.arrayElementVarHandle(long[].class);

    private final Object[] slots;
    private final long[] slotSeq;
    private final int mask;
    private final PaddedSequence tail = new PaddedSequence(0); // next sequence to claim (CAS by producers)
    private final PaddedSequence head = new PaddedSequence(0); // next sequence to consume (consumer only)

    public MpscRingBuffer(int capacity, Supplier<T> factory) {
        if (Integer.bitCount(capacity) != 1) throw new IllegalArgumentException("capacity must be a power of 2");
        slots = new Object[capacity];
        slotSeq = new long[capacity];
        for (int i = 0; i < capacity; i++) {
            slots[i] = factory.get();
            slotSeq[i] = i;
        }
        mask = capacity - 1;
    }

    @Override
    public long tryClaim() {
        while (true) {
            long pos = tail.getVolatile();
            long seq = (long) SEQ.getAcquire(slotSeq, (int) pos & mask);
            long diff = seq - pos;
            if (diff == 0) {
                if (tail.compareAndSet(pos, pos + 1)) {
                    return pos;
                }
                // lost the race to another producer: retry
            } else if (diff < 0) {
                return -1; // the slot still holds an unconsumed event from the previous lap: full
            }
            // diff > 0: another producer already claimed pos; reload tail and retry
            Thread.onSpinWait();
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public T get(long sequence) {
        return (T) slots[(int) sequence & mask];
    }

    @Override
    public void publish(long sequence) {
        SEQ.setRelease(slotSeq, (int) sequence & mask, sequence + 1);
    }

    @Override
    public int drain(EventHandler<T> handler, int limit) throws Exception {
        long h = head.getPlain();
        int n = 0;
        while (n < limit) {
            long pos = h + n;
            if ((long) SEQ.getAcquire(slotSeq, (int) pos & mask) != pos + 1) {
                break; // next slot not published yet (maybe a slow producer): stop here to keep order
            }
            n++;
        }
        for (int i = 0; i < n; i++) {
            long pos = h + i;
            handler.onEvent(get(pos), pos, i == n - 1);
            SEQ.setRelease(slotSeq, (int) pos & mask, pos + slots.length);
        }
        if (n > 0) {
            head.setRelease(h + n);
        }
        return n;
    }

    @Override
    public int capacity() {
        return slots.length;
    }

    @Override
    public long size() {
        return Math.max(0, tail.getAcquire() - head.getAcquire());
    }
}
