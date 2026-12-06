package com.exchange.core.snapshot;

import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.JournalFiles;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Splits a snapshot into the part that must stop the engine and the part that must not:
 * <ul>
 *   <li>engine thread: copy the state into a byte array (in-memory, a few ms for a large book). Matching is
 *       paused only for this.</li>
 *   <li>background thread: write the file, fsync, rename, fsync the directory, then delete journal segments
 *       that every kept snapshot already covers (log compaction). Matching carries on meanwhile.</li>
 * </ul>
 * Alternative used by bigger systems: let a replica replay the journal and snapshot itself, so the primary
 * never pauses at all.
 */
public final class SnapshotWriter implements Consumer<MatchingEngine>, AutoCloseable {
    private final SnapshotStore store;
    private final Path journalDir;
    private final ExecutorService io = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "snapshot-writer");
        t.setDaemon(true);
        return t;
    });
    private final AtomicLong lastWrittenSequence = new AtomicLong(-1);
    private volatile long lastPauseMicros;
    private volatile long lastBytes;

    public SnapshotWriter(SnapshotStore store, Path journalDir) {
        this.store = store;
        this.journalDir = journalDir;
    }

    /** Engine thread. */
    @Override
    public void accept(MatchingEngine engine) {
        long t0 = System.nanoTime();
        byte[] data = SnapshotStore.serialize(engine);
        long seq = engine.lastSequence();
        lastPauseMicros = (System.nanoTime() - t0) / 1_000;
        lastBytes = data.length;
        io.execute(() -> {
            try {
                store.write(seq, data);
                var kept = store.list();
                if (!kept.isEmpty()) {
                    JournalFiles.deleteSegmentsCoveredBy(journalDir, kept.get(0).sequence());
                }
                lastWrittenSequence.set(seq);
            } catch (IOException e) {
                System.err.println("snapshot at " + seq + " failed: " + e); // the journal still has everything
            }
        });
    }

    public long lastWrittenSequence() {
        return lastWrittenSequence.get();
    }

    public long lastPauseMicros() {
        return lastPauseMicros;
    }

    public long lastBytes() {
        return lastBytes;
    }

    @Override
    public void close() throws InterruptedException {
        io.shutdown();
        io.awaitTermination(30, TimeUnit.SECONDS);
    }
}
