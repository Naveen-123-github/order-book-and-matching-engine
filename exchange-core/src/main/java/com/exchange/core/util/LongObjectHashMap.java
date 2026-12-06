package com.exchange.core.util;

import java.util.Arrays;
import java.util.function.Consumer;

/**
 * Open-addressing hash map from primitive long to an object, with linear probing.
 *
 * <p>Why not {@code HashMap<Long, V>}? Every put boxes the key into a {@code Long} (an allocation) and every
 * entry is a separate {@code Node} object scattered on the heap. Here keys and values sit in two flat arrays:
 * no per-entry garbage for the GC, and probing walks neighbouring memory, which is cache friendly.
 *
 * <p>Deletion uses backward-shift instead of tombstones, so lookups never slow down after many cancels.
 * Not thread safe: it is only touched by the single matching thread.
 */
public final class LongObjectHashMap<V> {
    private static final double LOAD_FACTOR = 0.5;

    private long[] keys;
    private Object[] values; // null = empty slot
    private int mask;
    private int size;
    private int resizeThreshold;

    public LongObjectHashMap(int expectedSize) {
        int capacity = Integer.highestOneBit((int) Math.max(4, Math.ceil(expectedSize / LOAD_FACTOR)) - 1) << 1;
        allocate(capacity);
    }

    private void allocate(int capacity) {
        keys = new long[capacity];
        values = new Object[capacity];
        mask = capacity - 1;
        resizeThreshold = (int) (capacity * LOAD_FACTOR);
    }

    private static int hash(long key) {
        long h = key * 0x9E3779B97F4A7C15L; // Fibonacci hashing spreads sequential ids
        return (int) (h ^ (h >>> 32));
    }

    @SuppressWarnings("unchecked")
    public V get(long key) {
        int idx = hash(key) & mask;
        Object v;
        while ((v = values[idx]) != null) {
            if (keys[idx] == key) {
                return (V) v;
            }
            idx = (idx + 1) & mask;
        }
        return null;
    }

    public boolean containsKey(long key) {
        return get(key) != null;
    }

    /** @return the previous value, or null. Null values are not allowed. */
    @SuppressWarnings("unchecked")
    public V put(long key, V value) {
        if (value == null) {
            throw new IllegalArgumentException("null values not supported");
        }
        int idx = hash(key) & mask;
        Object v;
        while ((v = values[idx]) != null) {
            if (keys[idx] == key) {
                values[idx] = value;
                return (V) v;
            }
            idx = (idx + 1) & mask;
        }
        keys[idx] = key;
        values[idx] = value;
        if (++size > resizeThreshold) {
            rehash(keys.length << 1);
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    public V remove(long key) {
        int idx = hash(key) & mask;
        Object v;
        while ((v = values[idx]) != null) {
            if (keys[idx] == key) {
                values[idx] = null;
                size--;
                shiftBack(idx);
                return (V) v;
            }
            idx = (idx + 1) & mask;
        }
        return null;
    }

    /**
     * After emptying slot {@code gap}, pull later entries of the same probe run back into it so that every
     * remaining key is still reachable from its home slot without crossing an empty slot.
     */
    private void shiftBack(int gap) {
        int idx = (gap + 1) & mask;
        while (values[idx] != null) {
            int home = hash(keys[idx]) & mask;
            // distance from home to idx >= distance from gap to idx  <=> gap lies on the probe path of this key
            if (((idx - home) & mask) >= ((idx - gap) & mask)) {
                keys[gap] = keys[idx];
                values[gap] = values[idx];
                values[idx] = null;
                gap = idx;
            }
            idx = (idx + 1) & mask;
        }
    }

    private void rehash(int newCapacity) {
        long[] oldKeys = keys;
        Object[] oldValues = values;
        allocate(newCapacity);
        for (int i = 0; i < oldValues.length; i++) {
            if (oldValues[i] != null) {
                int idx = hash(oldKeys[i]) & mask;
                while (values[idx] != null) {
                    idx = (idx + 1) & mask;
                }
                keys[idx] = oldKeys[i];
                values[idx] = oldValues[i];
            }
        }
    }

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    public void clear() {
        Arrays.fill(values, null);
        size = 0;
    }

    @FunctionalInterface
    public interface EntryConsumer<V> {
        void accept(long key, V value);
    }

    @SuppressWarnings("unchecked")
    public void forEach(EntryConsumer<? super V> consumer) {
        for (int i = 0; i < values.length; i++) {
            if (values[i] != null) {
                consumer.accept(keys[i], (V) values[i]);
            }
        }
    }

    @SuppressWarnings("unchecked")
    public void forEachValue(Consumer<? super V> consumer) {
        for (Object v : values) {
            if (v != null) {
                consumer.accept((V) v);
            }
        }
    }
}
