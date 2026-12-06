package com.exchange.core.journal;

import com.exchange.core.domain.Command;

import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.function.Consumer;

/**
 * Reads journal segments in order and hands every valid record after a given sequence to a consumer.
 *
 * <p>Rules:
 * <ul>
 *   <li>Sequences must be contiguous (n, n+1, n+2...). A gap means lost data: refuse to start.</li>
 *   <li>A bad record at the very end of the <i>last</i> segment is a torn write from a crash: stop there and
 *       report where valid data ends, so the caller can truncate the file.</li>
 *   <li>A bad record anywhere else is corruption: refuse to start.</li>
 * </ul>
 */
public final class JournalReader {

    /**
     * @param lastSequence           last valid sequence found (or {@code afterSequence} if none)
     * @param replayed               records passed to the consumer
     * @param tornSegment            segment containing a torn tail, or null
     * @param validBytesInTornSegment where valid data ends in that segment
     */
    public record Result(long lastSequence, long replayed, Path tornSegment, long validBytesInTornSegment) {
        public boolean torn() {
            return tornSegment != null;
        }
    }

    private JournalReader() {
    }

    public static Result replay(Path dir, long afterSequence, Consumer<Command> consumer) throws IOException {
        List<Path> segments = JournalFiles.segments(dir);
        JournalCodec codec = new JournalCodec();
        Command cmd = new Command();
        long last = afterSequence;
        long replayed = 0;
        boolean sawAny = false;
        for (int i = 0; i < segments.size(); i++) {
            Path seg = segments.get(i);
            boolean lastSegment = i == segments.size() - 1;
            // skip segments that end before the snapshot: the next segment starts at or below afterSequence + 1
            if (!lastSegment && JournalFiles.firstSequenceOf(segments.get(i + 1)) <= afterSequence + 1) {
                continue;
            }
            try (FileChannel ch = FileChannel.open(seg, StandardOpenOption.READ)) {
                MappedByteBuffer buf = ch.map(FileChannel.MapMode.READ_ONLY, 0, ch.size());
                while (true) {
                    JournalCodec.Result r = codec.decode(buf, cmd);
                    if (r == JournalCodec.Result.END) {
                        break;
                    }
                    if (r == JournalCodec.Result.TORN) {
                        if (!lastSegment) {
                            throw new JournalCorruptedException("bad record in " + seg + " at byte " + buf.position()
                                    + " and it is not the last segment");
                        }
                        return new Result(last, replayed, seg, buf.position());
                    }
                    if (cmd.sequence <= afterSequence) {
                        continue; // already covered by the snapshot
                    }
                    if (cmd.sequence != last + 1) {
                        throw new JournalCorruptedException("sequence gap in " + seg + ": expected " + (last + 1)
                                + " but found " + cmd.sequence + (sawAny ? "" : " (journal does not reach back to the snapshot)"));
                    }
                    consumer.accept(cmd);
                    last = cmd.sequence;
                    replayed++;
                    sawAny = true;
                }
            }
        }
        return new Result(last, replayed, null, 0);
    }

    /** Cut a torn tail off so new segments can follow the last valid record. */
    public static void truncateTornTail(Result result) throws IOException {
        if (!result.torn()) return;
        try (FileChannel ch = FileChannel.open(result.tornSegment(), StandardOpenOption.WRITE)) {
            ch.truncate(result.validBytesInTornSegment());
            ch.force(true);
        }
    }
}
