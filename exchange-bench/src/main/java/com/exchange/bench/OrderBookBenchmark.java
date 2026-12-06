package com.exchange.bench;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.domain.Command;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.sim.OrderFlowGenerator;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Average cost per command of the matching engine alone (single thread, no queues, no I/O), comparing the
 * tree and array level indexes. The pool on/off comparison lives in {@link BookLatencyHarness}: building a
 * fresh pool for every invocation here would put its garbage inside the measured region.
 *
 * <p>Each invocation replays the same 100k pre-generated commands into a fresh engine, so we measure
 * matching and not the random generator.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = {"-Xms2g", "-Xmx2g"})
public class OrderBookBenchmark {
    static final int COMMANDS = 100_000;

    @Param({"TREE", "ARRAY"})
    public BookType bookType;


    private Command[] commands;
    private List<SymbolConfig> symbols;
    private MatchingEngine engine;

    @Setup(Level.Trial)
    public void generate() {
        OrderFlowGenerator gen = new OrderFlowGenerator(42, 4, 10_000, 1_000, 1);
        commands = new Command[COMMANDS];
        for (int i = 0; i < COMMANDS; i++) {
            commands[i] = gen.next(new Command());
            commands[i].sequence = i + 1;
        }
        symbols = List.of(
                new SymbolConfig(0, "S0", 5_000, 15_000, bookType),
                new SymbolConfig(1, "S1", 5_000, 15_000, bookType),
                new SymbolConfig(2, "S2", 5_000, 15_000, bookType),
                new SymbolConfig(3, "S3", 5_000, 15_000, bookType));
    }

    @Setup(Level.Invocation)
    public void freshEngine() {
        engine = new MatchingEngine(symbols, 0, ExecutionListener.NO_OP);
    }

    @Benchmark
    @OperationsPerInvocation(COMMANDS)
    public MatchingEngine replay() {
        for (Command c : commands) {
            engine.onCommand(c);
        }
        return engine;
    }
}
