package com.exchange.core.journal;

import com.exchange.core.domain.Command;
import com.exchange.core.testkit.RandomCommands;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class JournalTest {
    enum Kind { CHANNEL, MMAP }

    private static final int SEGMENT = 64 * 1024; // small, so every test spans many segment files

    @TempDir
    Path dir;

    static Journal open(Kind kind, Path dir, long lastSequence) throws IOException {
        return kind == Kind.CHANNEL
                ? new FileChannelJournal(dir, SEGMENT, SyncPolicy.BATCH, lastSequence)
                : new MappedJournal(dir, SEGMENT, SyncPolicy.BATCH, lastSequence);
    }

    static List<Command> commands(int n, long seed) {
        RandomCommands gen = new RandomCommands(seed, 3, 1_000);
        List<Command> out = new ArrayList<>();
        for (int i = 0; i < n; i++) out.add(gen.next(new Command()));
        return out;
    }

    static void write(Journal j, List<Command> cmds, int from, int to) throws IOException {
        for (int i = from; i < to; i++) {
            j.append(cmds.get(i));
            if (i % 100 == 99) j.commit();
        }
        j.commit();
    }

    static List<String> readAll(Path dir, long after) throws IOException {
        List<String> out = new ArrayList<>();
        JournalReader.replay(dir, after, c -> out.add(c.toString()));
        return out;
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void roundTripAcrossManySegments(Kind kind) throws IOException {
        List<Command> cmds = commands(50_000, 1);
        try (Journal j = open(kind, dir, 0)) {
            write(j, cmds, 0, cmds.size());
            assertEquals(50_000, j.committedSequence());
        }
        assertTrue(JournalFiles.segments(dir).size() > 30);
        assertEquals(cmds.stream().map(Command::toString).toList(), readAll(dir, 0));
        assertEquals(cmds.subList(40_000, 50_000).stream().map(Command::toString).toList(), readAll(dir, 40_000));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void tornLastRecordIsCutAndWritingResumes(Kind kind) throws IOException {
        List<Command> cmds = commands(10_000, 2);
        try (Journal j = open(kind, dir, 0)) {
            write(j, cmds, 0, 5_000);
        }
        corruptRecord(dir, 5_000); // crash in the middle of writing record 5000

        JournalReader.Result r = JournalReader.replay(dir, 0, c -> { });
        assertTrue(r.torn());
        assertEquals(4_999, r.lastSequence());
        JournalReader.truncateTornTail(r);

        // restart: a new journal continues after the last valid record
        try (Journal j = open(kind, dir, r.lastSequence())) {
            write(j, cmds, 4_999, 10_000);
        }
        JournalReader.Result again = JournalReader.replay(dir, 0, c -> { });
        assertFalse(again.torn());
        assertEquals(10_000, again.lastSequence());
        assertEquals(cmds.stream().map(Command::toString).toList(), readAll(dir, 0));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void corruptionBeforeTheEndIsFatal(Kind kind) throws IOException {
        List<Command> cmds = commands(5_000, 3);
        try (Journal j = open(kind, dir, 0)) {
            write(j, cmds, 0, cmds.size());
        }
        corruptRecord(dir, 100); // a record in an early segment
        assertThrows(JournalCorruptedException.class, () -> JournalReader.replay(dir, 0, c -> { }));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void missingSegmentIsDetectedAsGap(Kind kind) throws IOException {
        List<Command> cmds = commands(5_000, 4);
        try (Journal j = open(kind, dir, 0)) {
            write(j, cmds, 0, cmds.size());
        }
        Files.delete(JournalFiles.segments(dir).get(3));
        JournalCorruptedException e = assertThrows(JournalCorruptedException.class,
                () -> JournalReader.replay(dir, 0, c -> { }));
        assertTrue(e.getMessage().contains("gap"), e.getMessage());
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void compactionDeletesOnlyFullyCoveredSegments(Kind kind) throws IOException {
        List<Command> cmds = commands(5_000, 5);
        try (Journal j = open(kind, dir, 0)) {
            write(j, cmds, 0, cmds.size());
        }
        int before = JournalFiles.segments(dir).size();
        int deleted = JournalFiles.deleteSegmentsCoveredBy(dir, 3_000);
        assertTrue(deleted > 0 && deleted < before);
        assertEquals(cmds.subList(3_000, 5_000).stream().map(Command::toString).toList(), readAll(dir, 3_000));
    }

    /** Flip a byte in the payload of the record with this sequence, wherever it lives. */
    public static void corruptRecord(Path dir, long sequence) throws IOException {
        Path target = null;
        for (Path p : JournalFiles.segments(dir)) {
            if (JournalFiles.firstSequenceOf(p) <= sequence) target = p;
        }
        long offset = (sequence - JournalFiles.firstSequenceOf(target)) * JournalCodec.RECORD + JournalCodec.HEADER + 20;
        try (FileChannel ch = FileChannel.open(target, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer b = ByteBuffer.allocate(1);
            ch.read(b, offset);
            b.flip();
            byte v = b.get();
            ch.write(ByteBuffer.wrap(new byte[]{(byte) (v ^ 0x5A)}), offset);
        }
    }
}
