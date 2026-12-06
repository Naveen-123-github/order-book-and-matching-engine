package com.exchange.bench;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.domain.Command;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.sim.OrderFlowGenerator;
import org.HdrHistogram.Histogram;

import java.util.List;

/**
 * Latency distribution of single engine operations (no queues), plus bytes allocated per command.
 * JMH gives averages; for trading systems the tail (p99, p99.9) matters more, so we time every command
 * individually with {@code System.nanoTime()} (about 20-30 ns of its own overhead, included in the numbers).
 *
 * <pre>
 * java -cp exchange-bench/target/benchmarks.jar com.exchange.bench.BookLatencyHarness --book=ARRAY --pool=262144
 * </pre>
 */
public final class BookLatencyHarness {

    public static void main(String[] args) {
        BookType type = BookType.valueOf(Stats.arg(args, "book", "TREE"));
        int pool = Integer.parseInt(Stats.arg(args, "pool", "262144"));
        int n = Integer.parseInt(Stats.arg(args, "commands", "5000000"));
        int warmup = Integer.parseInt(Stats.arg(args, "warmup", "2000000"));

        List<SymbolConfig> symbols = List.of(
                new SymbolConfig(0, "S0", 5_000, 15_000, type), new SymbolConfig(1, "S1", 5_000, 15_000, type),
                new SymbolConfig(2, "S2", 5_000, 15_000, type), new SymbolConfig(3, "S3", 5_000, 15_000, type));

        // pre-generate so we time the engine, not the generator
        Command[] commands = new Command[warmup + n];
        OrderFlowGenerator gen = new OrderFlowGenerator(42, symbols.size(), 10_000, 1_000, 1);
        for (int i = 0; i < commands.length; i++) {
            commands[i] = gen.next(new Command());
            commands[i].sequence = i + 1;
        }

        MatchingEngine engine = new MatchingEngine(symbols, pool, ExecutionListener.NO_OP);
        for (int i = 0; i < warmup; i++) engine.onCommand(commands[i]);

        Histogram h = new Histogram(10_000_000_000L, 3);
        long[] gcBefore = Stats.gcSnapshot();
        long allocBefore = Stats.threadAllocatedBytes();
        long start = System.nanoTime();
        for (int i = warmup; i < commands.length; i++) {
            long t0 = System.nanoTime();
            engine.onCommand(commands[i]);
            h.recordValue(System.nanoTime() - t0);
        }
        long elapsed = System.nanoTime() - start;
        long allocated = Stats.threadAllocatedBytes() - allocBefore;

        System.out.printf("book=%s pool=%d  %s%n", type, pool, Stats.percentiles(h, 1, "ns"));
        System.out.printf("  throughput=%,.0f cmds/s  alloc=%.1f bytes/cmd  pool-misses=%,d  %s  resting=%,d%n",
                n / (elapsed / 1e9), allocated / (double) n, engine.pool().allocationsOnEmpty(),
                Stats.gcSince(gcBefore), engine.books().stream().mapToInt(b -> b.orderCount()).sum());
    }
}
