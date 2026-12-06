package com.exchange.core.journal;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.stream.Stream;

/** Naming and housekeeping for journal segment files: {@code journal-<first sequence>.log}. */
public final class JournalFiles {
    private JournalFiles() {
    }

    public static Path segmentPath(Path dir, long firstSequence) {
        return dir.resolve(String.format("journal-%020d.log", firstSequence));
    }

    public static long firstSequenceOf(Path segment) {
        String name = segment.getFileName().toString();
        return Long.parseLong(name.substring("journal-".length(), name.length() - ".log".length()));
    }

    /** All segments, oldest first. */
    public static List<Path> segments(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) return List.of();
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> {
                        String n = p.getFileName().toString();
                        return n.startsWith("journal-") && n.endsWith(".log");
                    })
                    .sorted((a, b) -> Long.compare(firstSequenceOf(a), firstSequenceOf(b)))
                    .toList();
        }
    }

    /**
     * fsync a directory. Creating or renaming a file changes the directory, and on Linux that change is only
     * durable once the directory itself is fsynced; otherwise a power cut can lose the new file's name even
     * though its contents were synced.
     */
    public static void fsyncDirectory(Path dir) throws IOException {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException e) {
            // some file systems / platforms do not allow opening directories; nothing more we can do there
            if (!System.getProperty("os.name").toLowerCase().contains("win")) throw e;
        }
    }

    /**
     * Delete segments whose every record is at or below {@code sequence} (they are covered by a snapshot).
     * A segment ends where the next one begins, so segment i is removable when segment i+1 starts at or
     * below sequence + 1.
     */
    public static int deleteSegmentsCoveredBy(Path dir, long sequence) throws IOException {
        List<Path> segs = segments(dir);
        int deleted = 0;
        for (int i = 0; i + 1 < segs.size(); i++) {
            if (firstSequenceOf(segs.get(i + 1)) <= sequence + 1) {
                Files.deleteIfExists(segs.get(i));
                deleted++;
            } else {
                break;
            }
        }
        return deleted;
    }
}
