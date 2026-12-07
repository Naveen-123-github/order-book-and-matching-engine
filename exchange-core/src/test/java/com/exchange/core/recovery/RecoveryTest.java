package com.exchange.core.recovery;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.Command;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.FileChannelJournal;
import com.exchange.core.journal.JournalFiles;
import com.exchange.core.journal.JournalTest;
import com.exchange.core.journal.SyncPolicy;
import com.exchange.core.snapshot.SnapshotStore;
import com.exchange.core.snapshot.SnapshotWriter;
import com.exchange.core.testkit.RandomCommands;
import com.exchange.core.testkit.RecordingListener;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecoveryTest {
    static final List<SymbolConfig> SYMBOLS = List.of(
            new SymbolConfig(0, "AAA", 900, 1_100, BookType.ARRAY),
            new SymbolConfig(1, "BBB", 900, 1_100, BookType.TREE),
            new SymbolConfig(2, "CCC", 900, 1_100, BookType.ARRAY));

    @TempDir
    Path dir;

    static List<Command> commands(int n, long seed) {
        RandomCommands gen = new RandomCommands(seed, 3, 1_000);
        List<Command> out = new ArrayList<>();
        for (int i = 0; i < n; i++) out.add(gen.next(new Command()));
        return out;
    }

    static MatchingEngine direct(List<Command> cmds, int count, ExecutionListener l) {
        MatchingEngine e = new MatchingEngine(SYMBOLS, 1024, l);
        for (int i = 0; i < count; i++) e.onCommand(cmds.get(i));
        return e;
    }

    @Test
    void snapshotRestoresExactStateIncludingQueuePriority() throws Exception {
        List<Command> cmds = commands(150_000, 11);
        MatchingEngine original = direct(cmds, 100_000, ExecutionListener.NO_OP);
        MatchingEngine restored = new MatchingEngine(SYMBOLS, 1024, ExecutionListener.NO_OP);
        SnapshotStore.restore(SnapshotStore.serialize(original), restored);
        assertEquals(original.dump(), restored.dump());

        // the two must also *behave* identically from here on
        RecordingListener a = new RecordingListener();
        RecordingListener b = new RecordingListener();
        original.setListener(a);
        restored.setListener(b);
        for (int i = 100_000; i < 150_000; i++) {
            original.onCommand(cmds.get(i));
            restored.onCommand(cmds.get(i));
        }
        assertEquals(a.events, b.events);
    }

    @Test
    void corruptNewestSnapshotFallsBackToOlderOne() throws Exception {
        List<Command> cmds = commands(20_000, 12);
        SnapshotStore store = new SnapshotStore(dir.resolve("snap"), 2);
        MatchingEngine e = direct(cmds, 10_000, ExecutionListener.NO_OP);
        String at10k = e.dump();
        store.write(10_000, SnapshotStore.serialize(e));
        for (int i = 10_000; i < 20_000; i++) e.onCommand(cmds.get(i));
        Path newest = store.write(20_000, SnapshotStore.serialize(e));
        byte[] bytes = Files.readAllBytes(newest);
        bytes[bytes.length / 2] ^= 1;
        Files.write(newest, bytes);

        MatchingEngine restored = new MatchingEngine(SYMBOLS, 1024, ExecutionListener.NO_OP);
        assertEquals(10_000, store.restoreLatest(restored).orElseThrow().sequence());
        assertEquals(at10k, restored.dump());
    }

    @Test
    void crashAfterRunningThroughThePipelineRecoversExactState() throws Exception {
        int n = 200_000;
        List<Command> cmds = commands(n, 13);
        Path journalDir = dir.resolve("journal");
        SnapshotStore store = new SnapshotStore(dir.resolve("snap"), 2);
        SnapshotWriter snapshots = new SnapshotWriter(store, journalDir);
        FileChannelJournal journal = new FileChannelJournal(journalDir, 256 * 1024, SyncPolicy.BATCH, 0);
        ExchangeCore core = new ExchangeCore(new MatchingEngine(SYMBOLS, 1024, ExecutionListener.NO_OP), journal, 0,
                new ExchangeCore.Config(1 << 12, 1 << 14, 256, WaitStrategy.YIELDING, WaitStrategy.YIELDING));
        core.onSnapshot(snapshots).start();
        for (int i = 0; i < n; i++) {
            core.submit(cmds.get(i));
            if (i == 60_000 || i == 120_000 || i == 170_000) core.requestSnapshot();
        }
        core.awaitQuiescent(60_000);
        snapshots.close();
        int segmentsLeft = JournalFiles.segments(journalDir).size();
        // "crash": stop the threads, never close the journal or take a final snapshot
        core.close();

        Recovery.Result r = Recovery.recover(SYMBOLS, 1024, store, journalDir, ExecutionListener.NO_OP);
        assertEquals(n, r.lastSequence());
        assertTrue(r.snapshotSequence() > 0, "should start from a snapshot");
        assertEquals(n - r.snapshotSequence(), r.replayed());
        assertEquals(direct(cmds, n, ExecutionListener.NO_OP).dump(), r.engine().dump());
        assertTrue(segmentsLeft < n * 55 / (256 * 1024) + 2, "old segments should have been compacted");
        assertEquals(2, store.list().size());
    }

    @Test
    void tornTailAfterCrashLosesOnlyTheTornRecord() throws Exception {
        int n = 30_000;
        List<Command> cmds = commands(n, 14);
        Path journalDir = dir.resolve("journal");
        try (FileChannelJournal j = new FileChannelJournal(journalDir, 128 * 1024, SyncPolicy.BATCH, 0)) {
            for (Command c : cmds) j.append(c);
            j.commit();
        }
        JournalTest.corruptRecord(journalDir, n);
        SnapshotStore store = new SnapshotStore(dir.resolve("snap"), 2);
        Recovery.Result r = Recovery.recover(SYMBOLS, 1024, store, journalDir, ExecutionListener.NO_OP);
        assertTrue(r.truncatedTornTail());
        assertEquals(n - 1, r.lastSequence());
        assertEquals(direct(cmds, n - 1, ExecutionListener.NO_OP).dump(), r.engine().dump());
    }

    /**
     * A downstream consumer (MySQL) lags behind: it has stored everything up to 15,000 while snapshots exist at
     * 20,000+. Events folded into a snapshot can't be re-emitted, so compaction must keep the snapshot at
     * 10,000 and the journal after it, and recovery must start there to regenerate events 15,001 onwards.
     * (Found by kill -9 testing of the full app: without this, MySQL silently lost ~86k trades.)
     */
    @Test
    void laggingConsumerHoldsBackCompactionAndRecoveryRegeneratesWhatItMissed() throws Exception {
        int n = 50_000;
        long consumer = 15_000;
        List<Command> cmds = commands(n, 15);
        Path journalDir = dir.resolve("journal");
        SnapshotStore store = new SnapshotStore(dir.resolve("snap"), 2);
        SnapshotWriter snapshots = new SnapshotWriter(store, journalDir, () -> consumer);
        FileChannelJournal journal = new FileChannelJournal(journalDir, 64 * 1024, SyncPolicy.BATCH, 0);
        ExchangeCore core = new ExchangeCore(new MatchingEngine(SYMBOLS, 1024, ExecutionListener.NO_OP), journal, 0,
                new ExchangeCore.Config(1 << 12, 1 << 14, 256, WaitStrategy.YIELDING, WaitStrategy.YIELDING));
        core.onSnapshot(snapshots).start();
        for (int i = 0; i < n; i++) {
            core.submit(cmds.get(i));
            if ((i + 1) % 10_000 == 0) {
                core.awaitQuiescent(10_000); // snapshot exactly at 10k, 20k, ...
                core.requestSnapshot();
            }
        }
        core.awaitQuiescent(60_000);
        snapshots.close();
        core.close();

        List<Long> kept = store.list().stream().map(SnapshotStore.Snapshot::sequence).toList();
        assertEquals(List.of(10_000L, 40_000L, 50_000L), kept, "newest two, plus the one the consumer needs");

        RecordingListener recovered = new RecordingListener();
        Recovery.Result r = Recovery.recover(SYMBOLS, 1024, store, journalDir, recovered, consumer);
        assertEquals(10_000, r.snapshotSequence());
        assertEquals(n, r.lastSequence());

        RecordingListener reference = new RecordingListener();
        direct(cmds, n, reference);
        assertEquals(after(reference.events, consumer), after(recovered.events, consumer),
                "every event the consumer is missing is re-emitted, identically");
        assertEquals(direct(cmds, n, ExecutionListener.NO_OP).dump(), r.engine().dump());

        // without a lagging consumer the old behaviour stands: start from the newest snapshot
        assertEquals(50_000, Recovery.recover(SYMBOLS, 1024, store, journalDir, ExecutionListener.NO_OP).snapshotSequence());
    }

    private static List<String> after(List<String> events, long seq) {
        return events.stream().filter(e -> {
            String s = e.substring(e.indexOf("seq=") + 4);
            return Long.parseLong(s.substring(0, s.indexOf(' '))) > seq;
        }).toList();
    }
}
