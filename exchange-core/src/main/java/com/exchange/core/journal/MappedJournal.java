package com.exchange.core.journal;

import com.exchange.core.domain.Command;

import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Journal written through a memory-mapped file ({@code mmap}).
 *
 * <p>Each segment is created at full size and mapped into the process's address space. Appending a record
 * is then just a memory write into the page cache: no system call at all. The kernel writes dirty pages back
 * to disk in the background; {@link MappedByteBuffer#force(int, int)} ({@code msync}) forces it when the sync
 * policy asks. The first write to each 4 KiB page causes a page fault while the kernel maps it in.
 *
 * <p>Trade-offs vs {@link FileChannelJournal}: cheaper appends, but the segment size is fixed up front, a
 * full disk shows up as a SIGBUS-style crash rather than an IOException, and Java cannot unmap a buffer
 * explicitly (it is released when the buffer is garbage collected).
 */
public final class MappedJournal implements Journal {
    private final Path dir;
    private final int segmentBytes;
    private final SyncPolicy policy;
    private final JournalCodec codec = new JournalCodec();
    private MappedByteBuffer mapped;
    private int forcedUpTo;
    private long lastAppended;
    private long committed;

    public MappedJournal(Path dir, int segmentBytes, SyncPolicy policy, long lastSequence) throws IOException {
        this.dir = Files.createDirectories(dir);
        this.segmentBytes = Math.max(JournalCodec.RECORD, segmentBytes);
        this.policy = policy;
        this.lastAppended = lastSequence;
        this.committed = lastSequence;
    }

    @Override
    public void append(Command c) throws IOException {
        if (mapped == null || mapped.remaining() < JournalCodec.RECORD) {
            roll(c.sequence);
        }
        codec.encode(c, mapped);
        lastAppended = c.sequence;
        if (policy == SyncPolicy.EVERY_COMMAND) {
            commit();
        }
    }

    @Override
    public void commit() {
        if (mapped == null) return;
        int pos = mapped.position();
        if (policy != SyncPolicy.NONE && pos > forcedUpTo) {
            mapped.force(forcedUpTo, pos - forcedUpTo);
            forcedUpTo = pos;
        }
        committed = lastAppended;
    }

    private void roll(long firstSequence) throws IOException {
        if (mapped != null) {
            commit();
        }
        try (FileChannel ch = FileChannel.open(JournalFiles.segmentPath(dir, firstSequence),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            // the mapping stays valid after the channel is closed
            mapped = ch.map(FileChannel.MapMode.READ_WRITE, 0, segmentBytes);
        }
        forcedUpTo = 0;
        if (policy != SyncPolicy.NONE) JournalFiles.fsyncDirectory(dir);
    }

    @Override
    public long committedSequence() {
        return committed;
    }

    @Override
    public void close() {
        if (mapped != null) {
            commit();
            mapped.force();
            mapped = null;
        }
    }
}
