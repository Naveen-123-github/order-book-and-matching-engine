package com.exchange.core.recovery;

import com.exchange.core.book.SymbolConfig;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.JournalReader;
import com.exchange.core.snapshot.SnapshotStore;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * Rebuilds the engine after a restart or crash:
 * <ol>
 *   <li>load the newest valid snapshot (state as of sequence S)</li>
 *   <li>replay journal records S+1 .. N through the same deterministic engine</li>
 *   <li>cut off a torn last record, if the crash left one</li>
 * </ol>
 * Replayed events go to {@code replayListener}; downstream consumers must therefore be idempotent (the
 * database uses unique keys on trade id), because events from before the crash may be delivered again.
 */
public final class Recovery {

    public record Result(MatchingEngine engine, long lastSequence, long snapshotSequence, long replayed,
                         boolean truncatedTornTail, long millis) {
    }

    private Recovery() {
    }

    public static Result recover(List<SymbolConfig> symbols, int poolSize, SnapshotStore snapshots, Path journalDir,
                                 ExecutionListener replayListener) throws IOException {
        long start = System.nanoTime();
        MatchingEngine engine = new MatchingEngine(symbols, poolSize, replayListener);
        long snapshotSeq = snapshots.restoreLatest(engine).map(SnapshotStore.Snapshot::sequence).orElse(0L);
        JournalReader.Result r = JournalReader.replay(journalDir, snapshotSeq, engine::onCommand);
        JournalReader.truncateTornTail(r);
        engine.setListener(ExecutionListener.NO_OP);
        return new Result(engine, r.lastSequence(), snapshotSeq, r.replayed(), r.torn(),
                (System.nanoTime() - start) / 1_000_000);
    }
}
