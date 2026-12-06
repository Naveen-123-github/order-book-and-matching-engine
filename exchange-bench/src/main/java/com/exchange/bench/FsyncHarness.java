package com.exchange.bench;

import org.HdrHistogram.Histogram;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Raw cost of making 55 bytes (one journal record) durable, three ways:
 * write() only (page cache), write()+fdatasync (force(false)), write()+fsync (force(true)).
 * This is the number that decides whether "fsync every order" is affordable, and why group commit exists.
 */
public final class FsyncHarness {
    public static void main(String[] args) throws Exception {
        int n = Integer.parseInt(Stats.arg(args, "writes", "3000"));
        Path dir = Path.of(Stats.arg(args, "dir", System.getProperty("java.io.tmpdir")));
        for (String mode : new String[]{"write-only", "write+fdatasync", "write+fsync"}) {
            Path file = Files.createTempFile(dir, "fsync", ".bin");
            Histogram h = new Histogram(10_000_000_000L, 3);
            try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
                ByteBuffer rec = ByteBuffer.allocateDirect(55);
                for (int i = 0; i < n + 200; i++) {
                    rec.clear();
                    long t0 = System.nanoTime();
                    ch.write(rec);
                    if (mode.equals("write+fdatasync")) ch.force(false);
                    if (mode.equals("write+fsync")) ch.force(true);
                    if (i >= 200) h.recordValue(System.nanoTime() - t0);
                }
            }
            Files.delete(file);
            System.out.printf("%-16s %s%n", mode, Stats.percentiles(h, 1_000, "us"));
        }
    }
}
