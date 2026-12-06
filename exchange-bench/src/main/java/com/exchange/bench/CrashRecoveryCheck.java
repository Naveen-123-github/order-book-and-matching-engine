package com.exchange.bench;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.Command;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.FileChannelJournal;
import com.exchange.core.journal.Journal;
import com.exchange.core.journal.MappedJournal;
import com.exchange.core.journal.SyncPolicy;
import com.exchange.core.recovery.Recovery;
import com.exchange.core.sim.OrderFlowGenerator;
import com.exchange.core.snapshot.SnapshotStore;
import com.exchange.core.snapshot.SnapshotWriter;

import java.nio.file.Path;
import java.util.List;

/**
 * Real crash test, driven by {@code scripts/crash-test.sh}:
 * <ul>
 *   <li>{@code run}: recover whatever is on disk, then keep feeding the deterministic order stream into the
 *       threaded engine with a real journal and periodic snapshots, until the process is killed with
 *       {@code kill -9} (no shutdown hooks, no flushing, nothing).</li>
 *   <li>{@code verify}: recover from disk, regenerate the first N commands of the same stream, run them
 *       through a fresh engine directly and require byte-identical state.</li>
 * </ul>
 * Because command i of the stream is always the same, the commands lost in the crash (submitted but not
 * committed) are simply generated and submitted again on restart.
 */
public final class CrashRecoveryCheck {
    static final List<SymbolConfig> SYMBOLS = List.of(
            new SymbolConfig(0, "S0", 5_000, 15_000, BookType.ARRAY),
            new SymbolConfig(1, "S1", 5_000, 15_000, BookType.TREE),
            new SymbolConfig(2, "S2", 5_000, 15_000, BookType.ARRAY));

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        Path dir = Path.of(Stats.arg(args, "dir", "data/crash-test"));
        String journalKind = Stats.arg(args, "journal", "channel");
        SnapshotStore store = new SnapshotStore(dir.resolve("snapshots"), 2);
        Path journalDir = dir.resolve("journal");

        Recovery.Result r = Recovery.recover(SYMBOLS, 1 << 18, store, journalDir, ExecutionListener.NO_OP);
        System.out.printf("recovered: lastSequence=%,d fromSnapshot=%,d replayed=%,d tornTail=%s in %d ms%n",
                r.lastSequence(), r.snapshotSequence(), r.replayed(), r.truncatedTornTail(), r.millis());

        if (mode.equals("verify")) {
            OrderFlowGenerator gen = new OrderFlowGenerator(7, SYMBOLS.size(), 10_000, 500, 1);
            MatchingEngine expected = new MatchingEngine(SYMBOLS, 1 << 18, ExecutionListener.NO_OP);
            Command c = new Command();
            for (long i = 1; i <= r.lastSequence(); i++) {
                gen.next(c);
                c.sequence = i;
                expected.onCommand(c);
            }
            boolean ok = expected.dump().equals(r.engine().dump());
            System.out.println(ok ? "VERIFY OK: recovered state is identical to a clean run of "
                    + r.lastSequence() + " commands" : "VERIFY FAILED");
            System.exit(ok ? 0 : 1);
        }

        // run mode
        Journal journal = journalKind.equals("mmap")
                ? new MappedJournal(journalDir, 32 << 20, SyncPolicy.BATCH, r.lastSequence())
                : new FileChannelJournal(journalDir, 32L << 20, SyncPolicy.BATCH, r.lastSequence());
        SnapshotWriter snapshots = new SnapshotWriter(store, journalDir);
        ExchangeCore core = new ExchangeCore(r.engine(), journal, r.lastSequence(),
                new ExchangeCore.Config(1 << 14, 1 << 16, 512, WaitStrategy.YIELDING, WaitStrategy.YIELDING));
        core.onSnapshot(snapshots).subscribe((e, s, end) -> { }).start();

        OrderFlowGenerator gen = new OrderFlowGenerator(7, SYMBOLS.size(), 10_000, 500, 1);
        Command c = new Command();
        for (long i = 1; i <= r.lastSequence(); i++) gen.next(c); // skip what is already durable
        long submitted = r.lastSequence();
        long nextReport = System.currentTimeMillis() + 1000;
        while (true) {
            gen.next(c);
            core.submit(c);
            if (++submitted % 250_000 == 0) core.requestSnapshot();
            if (System.currentTimeMillis() > nextReport) {
                System.out.printf("running: submitted=%,d committed=%,d snapshot=%,d%n", submitted,
                        core.processedSequence(), snapshots.lastWrittenSequence());
                nextReport += 1000;
            }
        }
    }
}
