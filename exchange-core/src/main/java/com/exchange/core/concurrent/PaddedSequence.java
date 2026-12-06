package com.exchange.core.concurrent;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/*
 * False sharing: CPU caches move memory in 64-byte lines. If the producer's counter and the consumer's
 * counter sit in the same line, every write by one core invalidates the other core's copy, even though
 * they never touch the same variable. The fix is padding: put 7 unused longs on each side of the value
 * so it owns a cache line. The JVM may reorder fields inside one class but keeps superclass fields before
 * subclass fields, so the padding goes into separate classes in the hierarchy (the same trick the LMAX
 * Disruptor and Agrona use). Java also has @jdk.internal.vm.annotation.Contended but it needs a JVM flag.
 */
abstract class LhsPadding {
    protected long p01, p02, p03, p04, p05, p06, p07;
}

abstract class Value extends LhsPadding {
    protected volatile long value;
}

abstract class RhsPadding extends Value {
    protected long p11, p12, p13, p14, p15, p16, p17;
}

/**
 * A long counter on its own cache line, with explicit memory-ordering operations.
 *
 * <ul>
 *   <li>{@link #setRelease}: all writes made before it become visible to a thread that later reads the
 *       value with {@link #getAcquire}. That is exactly the "publish an event" guarantee a queue needs,
 *       and it is cheaper than a full volatile write (no StoreLoad fence on x86).</li>
 *   <li>{@link #compareAndSet}: atomic CAS, compiled to {@code LOCK CMPXCHG} on x86. Used by multiple
 *       producers to claim slots without a lock.</li>
 * </ul>
 */
public final class PaddedSequence extends RhsPadding {
    private static final VarHandle VALUE;

    static {
        try {
            VALUE = MethodHandles.lookup().findVarHandle(Value.class, "value", long.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    public PaddedSequence(long initial) {
        VALUE.setRelease(this, initial);
    }

    public long getAcquire() {
        return (long) VALUE.getAcquire(this);
    }

    public long getPlain() {
        return (long) VALUE.get(this);
    }

    public void setRelease(long v) {
        VALUE.setRelease(this, v);
    }

    public long getVolatile() {
        return value;
    }

    public boolean compareAndSet(long expected, long v) {
        return VALUE.compareAndSet(this, expected, v);
    }

    @Override
    public String toString() {
        return Long.toString(getAcquire());
    }
}
