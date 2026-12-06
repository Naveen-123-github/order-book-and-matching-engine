package com.exchange.bench;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.Command;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.Journal;
import com.exchange.core.sim.OrderFlowGenerator;
import org.HdrHistogram.Histogram;

import java.util.List;

/**
 * End-to-end latency through the threaded pipeline: producer -> MPSC ring -> engine thread (sequence,
 * journal, match) -> SPSC ring -> dispatcher thread. Measured from the moment a command was <i>supposed</i>
 * to be sent until its first output event is dispatched.
 *
 * <p>Coordinated omission: if the system stalls for 10 ms, a naive load generator also stops sending, so
 * the stall shows up as one slow sample instead of the hundreds of orders that would have waited in real
 * life. Here the producer sends on a fixed schedule and the latency is measured from the scheduled time,
 * so a stall is charged to every order that should have been sent during it.
 *
 * <pre>
 * java -cp benchmarks.jar com.exchange.bench.PipelineLatencyHarness --rate=200000 --seconds=10 --wait=BUSY_SPIN
 * </pre>
 */
public final class PipelineLatencyHarness {

    public static void main(String[] args) throws Exception {
        int rate = Integer.parseInt(Stats.arg(args, "rate", "200000"));
        int seconds = Integer.parseInt(Stats.arg(args, "seconds", "10"));
        int warmupSeconds = Integer.parseInt(Stats.arg(args, "warmup", "5"));
        WaitStrategy wait = WaitStrategy.valueOf(Stats.arg(args, "wait", "BUSY_SPIN"));
        BookType type = BookType.valueOf(Stats.arg(args, "book", "ARRAY"));
        String journalArg = Stats.arg(args, "journal", "none");

        List<SymbolConfig> symbols = List.of(
                new SymbolConfig(0, "S0", 5_000, 15_000, type), new SymbolConfig(1, "S1", 5_000, 15_000, type),
                new SymbolConfig(2, "S2", 5_000, 15_000, type), new SymbolConfig(3, "S3", 5_000, 15_000, type));
        MatchingEngine engine = new MatchingEngine(symbols, 1 << 20, ExecutionListener.NO_OP);
        Journal journal = JournalFactory.create(journalArg);

        Histogram histogram = new Histogram(3); // auto-resizing: an overloaded journal can push latency to minutes
        histogram.setAutoResize(true);
        boolean[] recording = {false};
        long[] lastSeq = {-1};
        ExchangeCore core = new ExchangeCore(engine, journal, 0,
                new ExchangeCore.Config(1 << 16, 1 << 18, 1024, wait, wait));
        core.subscribe((e, seq, end) -> {
            if (e.sequence != lastSeq[0]) { // first event of each command
                lastSeq[0] = e.sequence;
                if (recording[0]) histogram.recordValue(System.nanoTime() - e.ingressNanos);
            }
        }).start();

        OrderFlowGenerator gen = new OrderFlowGenerator(42, symbols.size(), 10_000, 1_000, 1);
        Command cmd = new Command();
        long interval = 1_000_000_000L / rate;

        run(core, gen, cmd, interval, (long) warmupSeconds * rate);
        core.awaitQuiescent(60_000);
        histogram.reset();
        recording[0] = true; // only the dispatcher thread reads it after this point; awaitQuiescent gives the barrier
        long[] gcBefore = Stats.gcSnapshot();
        long sent = (long) seconds * rate;
        long start = System.nanoTime();
        run(core, gen, cmd, interval, sent);
        core.awaitQuiescent(120_000);
        long elapsed = System.nanoTime() - start;

        System.out.printf("pipeline wait=%s book=%s journal=%s target=%,d/s achieved=%,.0f/s%n",
                wait, type, journalArg, rate, sent / (elapsed / 1e9));
        System.out.println("  latency " + Stats.percentiles(histogram, 1_000, "us"));
        System.out.printf("  avg commands per journal commit=%.1f  %s%n",
                core.processor().averageBatchSize(), Stats.gcSince(gcBefore));
        core.close();
        journal.close();
    }

    private static void run(ExchangeCore core, OrderFlowGenerator gen, Command cmd, long intervalNanos, long count) {
        long next = System.nanoTime();
        for (long i = 0; i < count; i++) {
            while (System.nanoTime() < next) {
                Thread.onSpinWait();
            }
            gen.next(cmd);
            cmd.ingressNanos = next; // intended send time: corrects coordinated omission
            core.submit(cmd);
            next += intervalNanos;
        }
    }
}
