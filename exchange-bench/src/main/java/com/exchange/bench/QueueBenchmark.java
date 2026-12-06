package com.exchange.bench;

import com.exchange.core.concurrent.MpscRingBuffer;
import com.exchange.core.concurrent.SpscRingBuffer;
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Producer/consumer throughput of the lock-free rings against {@link ArrayBlockingQueue}, which uses one
 * ReentrantLock and two condition variables (the textbook monitor solution to the bounded buffer).
 *
 * <p>Read the {@code transferred} counter: it counts only events that actually moved from producer to
 * consumer. The raw benchmark score also counts failed offers (full) and empty polls, which are cheap and
 * would flatter whichever side spins most.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class QueueBenchmark {
    static final int CAPACITY = 1 << 14;

    public static final class Slot {
        long value;
    }

    @State(Scope.Group)
    public static class Spsc {
        SpscRingBuffer<Slot> ring;

        @Setup(Level.Iteration)
        public void setup() {
            ring = new SpscRingBuffer<>(CAPACITY, Slot::new);
        }
    }

    @State(Scope.Group)
    public static class Mpsc {
        MpscRingBuffer<Slot> ring;

        @Setup(Level.Iteration)
        public void setup() {
            ring = new MpscRingBuffer<>(CAPACITY, Slot::new);
        }
    }

    @State(Scope.Group)
    public static class Blocking {
        ArrayBlockingQueue<Long> queue;

        @Setup(Level.Iteration)
        public void setup() {
            queue = new ArrayBlockingQueue<>(CAPACITY);
        }
    }

    @State(Scope.Thread)
    public static class Producer {
        long value;
    }

    /** Per-consumer-thread counter of successfully received events, reported by JMH as ops/us. */
    @AuxCounters(AuxCounters.Type.OPERATIONS)
    @State(Scope.Thread)
    public static class Received {
        public long transferred;

        @Setup(Level.Iteration)
        public void reset() {
            transferred = 0;
        }
    }

    // ---------------------------------------------------------------- SPSC
    @Benchmark
    @Group("spsc")
    @GroupThreads(1)
    public boolean spscOffer(Spsc s, Producer p) {
        long seq = s.ring.tryClaim();
        if (seq < 0) return false;
        s.ring.get(seq).value = p.value++;
        s.ring.publish(seq);
        return true;
    }

    @Benchmark
    @Group("spsc")
    @GroupThreads(1)
    public void spscPoll(Spsc s, Received r, Blackhole bh) throws Exception {
        r.transferred += s.ring.drain((slot, seq, end) -> bh.consume(slot.value), 64);
    }

    // ---------------------------------------------------------------- MPSC (one producer: isolates the CAS cost)
    @Benchmark
    @Group("mpsc")
    @GroupThreads(1)
    public boolean mpscOffer(Mpsc s, Producer p) {
        long seq = s.ring.tryClaim();
        if (seq < 0) return false;
        s.ring.get(seq).value = p.value++;
        s.ring.publish(seq);
        return true;
    }

    @Benchmark
    @Group("mpsc")
    @GroupThreads(1)
    public void mpscPoll(Mpsc s, Received r, Blackhole bh) throws Exception {
        r.transferred += s.ring.drain((slot, seq, end) -> bh.consume(slot.value), 64);
    }

    // ---------------------------------------------------------------- ArrayBlockingQueue (lock + boxing)
    @Benchmark
    @Group("blocking")
    @GroupThreads(1)
    public boolean blockingOffer(Blocking s, Producer p) {
        return s.queue.offer(p.value++);
    }

    @Benchmark
    @Group("blocking")
    @GroupThreads(1)
    public void blockingPoll(Blocking s, Received r, Blackhole bh) {
        Long v = s.queue.poll();
        if (v != null) {
            r.transferred++;
            bh.consume(v);
        }
    }
}
