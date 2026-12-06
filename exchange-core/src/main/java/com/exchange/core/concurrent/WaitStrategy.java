package com.exchange.core.concurrent;

import java.util.concurrent.locks.LockSupport;

/**
 * What a consumer thread does when its queue is empty. A trade-off between latency and CPU:
 * <ul>
 *   <li>{@link #BUSY_SPIN}: never gives the core away. Lowest latency (no wake-up cost), but burns 100% of a
 *       core. Only sensible with a dedicated, isolated core (isolcpus + taskset in production).</li>
 *   <li>{@link #YIELDING}: spins a little, then {@code Thread.yield()} lets the OS scheduler run something else.</li>
 *   <li>{@link #PARKING}: spins, yields, then sleeps with {@code LockSupport.parkNanos}. Cheap on CPU, but each
 *       wake-up costs a context switch and timer slack, which shows up in the tail latency.</li>
 * </ul>
 */
public enum WaitStrategy {
    BUSY_SPIN {
        @Override
        public int idle(int counter) {
            Thread.onSpinWait(); // PAUSE instruction on x86
            return counter + 1;
        }
    },
    YIELDING {
        @Override
        public int idle(int counter) {
            if (counter < 100) {
                Thread.onSpinWait();
            } else {
                Thread.yield();
            }
            return counter + 1;
        }
    },
    PARKING {
        @Override
        public int idle(int counter) {
            if (counter < 100) {
                Thread.onSpinWait();
            } else if (counter < 200) {
                Thread.yield();
            } else {
                LockSupport.parkNanos(50_000);
            }
            return counter + 1;
        }
    };

    /** Called when there was no work. @return the new idle counter (reset to 0 when work arrives). */
    public abstract int idle(int counter);
}
