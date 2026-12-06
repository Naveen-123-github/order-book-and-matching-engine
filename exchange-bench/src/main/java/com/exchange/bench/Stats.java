package com.exchange.bench;

import org.HdrHistogram.Histogram;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;

/** Formatting helpers: percentiles, never averages, plus GC activity during the run. */
final class Stats {
    private Stats() {
    }

    static String percentiles(Histogram h, double divisor, String unit) {
        return String.format("count=%,d p50=%.2f%s p90=%.2f%s p99=%.2f%s p99.9=%.2f%s p99.99=%.2f%s max=%.2f%s",
                h.getTotalCount(),
                h.getValueAtPercentile(50) / divisor, unit,
                h.getValueAtPercentile(90) / divisor, unit,
                h.getValueAtPercentile(99) / divisor, unit,
                h.getValueAtPercentile(99.9) / divisor, unit,
                h.getValueAtPercentile(99.99) / divisor, unit,
                h.getMaxValue() / divisor, unit);
    }

    static long[] gcSnapshot() {
        long count = 0, millis = 0;
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            count += Math.max(0, gc.getCollectionCount());
            millis += Math.max(0, gc.getCollectionTime());
        }
        return new long[]{count, millis};
    }

    static String gcSince(long[] before) {
        long[] now = gcSnapshot();
        return String.format("gc: %d collections, %d ms total", now[0] - before[0], now[1] - before[1]);
    }

    /** Bytes allocated so far by the current thread (HotSpot-specific MXBean). */
    static long threadAllocatedBytes() {
        java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        if (bean instanceof com.sun.management.ThreadMXBean hs) {
            return hs.getThreadAllocatedBytes(Thread.currentThread().getId());
        }
        return -1;
    }

    static String arg(String[] args, String name, String dflt) {
        for (String a : args) {
            if (a.startsWith("--" + name + "=")) return a.substring(name.length() + 3);
        }
        return dflt;
    }
}
