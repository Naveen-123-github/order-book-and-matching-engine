package com.exchange.core.journal;

import com.exchange.core.domain.Command;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Journal written with plain {@code write()} system calls through a {@link FileChannel}.
 *
 * <p>Records are first encoded into a 1 MiB direct buffer (off-heap, so the kernel can copy from it without
 * an extra copy from the Java heap). {@link #commit()} turns the whole batch into one {@code write()} and,
 * depending on the {@link SyncPolicy}, one {@code fdatasync()} ({@code force(false)}: data, not metadata
 * such as the modification time).
 */
public final class FileChannelJournal implements Journal {
    private final Path dir;
    private final long segmentBytes;
    private final SyncPolicy policy;
    private final JournalCodec codec = new JournalCodec();
    private final ByteBuffer buffer = ByteBuffer.allocateDirect(1 << 20);
    private FileChannel channel;
    private long segmentPosition;
    private long lastAppended;
    private long committed;
    private boolean dirty;

    public FileChannelJournal(Path dir, long segmentBytes, SyncPolicy policy, long lastSequence) throws IOException {
        this.dir = Files.createDirectories(dir);
        this.segmentBytes = Math.max(JournalCodec.RECORD, segmentBytes);
        this.policy = policy;
        this.lastAppended = lastSequence;
        this.committed = lastSequence;
    }

    @Override
    public void append(Command c) throws IOException {
        if (channel == null || segmentPosition + JournalCodec.RECORD > segmentBytes) {
            roll(c.sequence);
        }
        if (buffer.remaining() < JournalCodec.RECORD) {
            writeBuffer();
        }
        codec.encode(c, buffer);
        segmentPosition += JournalCodec.RECORD;
        lastAppended = c.sequence;
        dirty = true;
        if (policy == SyncPolicy.EVERY_COMMAND) {
            commit();
        }
    }

    @Override
    public void commit() throws IOException {
        if (!dirty) return;
        writeBuffer();
        if (policy != SyncPolicy.NONE) {
            channel.force(false);
        }
        committed = lastAppended;
        dirty = false;
    }

    private void writeBuffer() throws IOException {
        buffer.flip();
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
        buffer.clear();
    }

    private void roll(long firstSequence) throws IOException {
        if (channel != null) {
            writeBuffer();
            if (policy != SyncPolicy.NONE) channel.force(false);
            channel.close();
        }
        channel = FileChannel.open(JournalFiles.segmentPath(dir, firstSequence),
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        segmentPosition = 0;
        if (policy != SyncPolicy.NONE) JournalFiles.fsyncDirectory(dir);
    }

    @Override
    public long committedSequence() {
        return committed;
    }

    @Override
    public void close() throws IOException {
        if (channel != null) {
            commit();
            channel.close();
            channel = null;
        }
    }
}
