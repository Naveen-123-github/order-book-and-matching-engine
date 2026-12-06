package com.exchange.core.concurrent;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Concurrency stress tests: no lost, duplicated or reordered events under real producer/consumer threads. */
class RingBufferTest {

    static final class Slot {
        int producer;
        long value;
    }

    @Test
    void spscDeliversEverythingInOrder() throws Exception {
        SpscRingBuffer<Slot> ring = new SpscRingBuffer<>(1024, Slot::new);
        long n = 5_000_000;
        Thread producer = new Thread(() -> {
            for (long i = 0; i < n; i++) {
                long seq;
                while ((seq = ring.tryClaim()) < 0) Thread.onSpinWait();
                ring.get(seq).value = i;
                ring.publish(seq);
            }
        });
        producer.start();
        long[] expected = {0};
        AtomicReference<String> error = new AtomicReference<>();
        while (expected[0] < n) {
            ring.drain((slot, s, end) -> {
                if (slot.value != expected[0] && error.get() == null) {
                    error.set("expected " + expected[0] + " got " + slot.value);
                }
                expected[0]++;
            }, 256);
        }
        producer.join();
        assertNull(error.get());
        assertEquals(0, ring.size());
    }

    @Test
    void spscBatchPublishMakesAllClaimedSlotsVisibleAtOnce() throws Exception {
        SpscRingBuffer<Slot> ring = new SpscRingBuffer<>(8, Slot::new);
        for (int i = 0; i < 5; i++) ring.get(ring.tryClaim()).value = i;
        assertEquals(0, ring.drain((s, q, e) -> { }, 100), "nothing visible before publish");
        ring.publish(4);
        long[] seen = new long[5];
        int[] k = {0};
        boolean[] lastFlag = new boolean[5];
        ring.drain((s, q, e) -> { lastFlag[k[0]] = e; seen[k[0]++] = s.value; }, 100);
        assertArrayEquals(new long[]{0, 1, 2, 3, 4}, seen);
        assertTrue(lastFlag[4], "endOfBatch on the last event");
    }

    @Test
    void spscReportsFullInsteadOfOverwriting() {
        SpscRingBuffer<Slot> ring = new SpscRingBuffer<>(4, Slot::new);
        for (int i = 0; i < 4; i++) ring.publish(ring.tryClaim());
        assertEquals(-1, ring.tryClaim());
        assertThrows(IllegalArgumentException.class, () -> new SpscRingBuffer<>(3, Slot::new));
    }

    @Test
    void mpscKeepsPerProducerOrderAndLosesNothing() throws Exception {
        MpscRingBuffer<Slot> ring = new MpscRingBuffer<>(1024, Slot::new);
        int producers = 4;
        long perProducer = 1_000_000;
        Thread[] threads = new Thread[producers];
        for (int p = 0; p < producers; p++) {
            int id = p;
            threads[p] = new Thread(() -> {
                for (long i = 0; i < perProducer; i++) {
                    long seq;
                    while ((seq = ring.tryClaim()) < 0) Thread.onSpinWait();
                    Slot s = ring.get(seq);
                    s.producer = id;
                    s.value = i;
                    ring.publish(seq);
                }
            });
            threads[p].start();
        }
        long[] next = new long[producers];
        long[] total = {0};
        AtomicReference<String> error = new AtomicReference<>();
        while (total[0] < producers * perProducer) {
            ring.drain((slot, s, end) -> {
                if (slot.value != next[slot.producer] && error.get() == null) {
                    error.set("producer " + slot.producer + " expected " + next[slot.producer] + " got " + slot.value);
                }
                next[slot.producer]++;
                total[0]++;
            }, 256);
        }
        for (Thread t : threads) t.join();
        assertNull(error.get());
        for (long v : next) assertEquals(perProducer, v);
        assertEquals(0, ring.drain((s, q, e) -> { }, 10));
    }

    @Test
    void mpscReportsFull() {
        MpscRingBuffer<Slot> ring = new MpscRingBuffer<>(2, Slot::new);
        ring.publish(ring.tryClaim());
        ring.publish(ring.tryClaim());
        assertEquals(-1, ring.tryClaim());
    }
}
