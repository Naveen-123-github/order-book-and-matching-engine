package com.exchange.core.snapshot;

import com.exchange.core.book.OrderBook;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.JournalFiles;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

/**
 * Point-in-time copies of the whole engine, so recovery replays only the journal written since the last
 * snapshot instead of everything since the beginning of time.
 *
 * <p>Writing is crash safe by construction: write to {@code *.tmp}, fsync the file, atomically rename it to
 * its final name, fsync the directory. A crash at any point leaves either the old snapshot set or the old set
 * plus one complete new snapshot; never a half-written file under a valid name. {@code rename(2)} within one
 * file system is atomic on POSIX, which is the whole trick. A CRC at the end catches anything else.
 *
 * <pre>
 *   int magic 'SNAP', int version, long lastSequence, long lastTradeId, long maxOrderId, int books,
 *   per book: int symbolId, int orders, then orders in priority order (bids best first, then asks):
 *             long id, long account, byte side, long price, long quantity, long remaining, long priorityTime
 *   int crc32c of everything above
 * </pre>
 */
public final class SnapshotStore {
    private static final int MAGIC = 0x534E4150; // "SNAP"
    private static final int VERSION = 1;

    private final Path dir;
    private final int keep;

    public SnapshotStore(Path dir, int keep) throws IOException {
        this.dir = Files.createDirectories(dir);
        this.keep = Math.max(1, keep);
    }

    public record Snapshot(Path path, long sequence) {
    }

    // ----------------------------------------------------------------------------------------- write side

    /** Serialize the engine to bytes. Must run on the engine thread (it reads live engine state). */
    public static byte[] serialize(MatchingEngine engine) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(1 << 20);
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            out.writeLong(engine.lastSequence());
            out.writeLong(engine.lastTradeId());
            out.writeLong(engine.maxOrderId());
            List<OrderBook> books = engine.books();
            out.writeInt(books.size());
            for (OrderBook book : books) {
                out.writeInt(book.config().symbolId());
                out.writeInt(book.orderCount());
                for (Side side : Side.values()) {
                    book.forEachOrder(side, o -> {
                        try {
                            out.writeLong(o.orderId);
                            out.writeLong(o.accountId);
                            out.writeByte(o.side.ordinal());
                            out.writeLong(o.price);
                            out.writeLong(o.quantity);
                            out.writeLong(o.remaining);
                            out.writeLong(o.priorityTime);
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    });
                }
            }
            out.flush();
            CRC32C crc = new CRC32C();
            byte[] body = bytes.toByteArray();
            crc.update(body);
            ByteBuffer result = ByteBuffer.allocate(body.length + 4);
            result.put(body).putInt((int) crc.getValue());
            return result.array();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Durably store serialized bytes. Safe to run on a background thread. */
    public Path write(long sequence, byte[] data) throws IOException {
        return write(sequence, data, Long.MAX_VALUE);
    }

    /**
     * @param consumerSequence how far the slowest downstream consumer of the event stream (e.g. MySQL) has got.
     *                         The newest snapshot at or before it is never pruned: recovery may need it to
     *                         regenerate the events that consumer has not stored yet.
     */
    public Path write(long sequence, byte[] data, long consumerSequence) throws IOException {
        Path finalPath = dir.resolve(String.format("snapshot-%020d.bin", sequence));
        Path tmp = dir.resolve(finalPath.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(data);
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        Files.move(tmp, finalPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        JournalFiles.fsyncDirectory(dir);
        prune(consumerSequence);
        return finalPath;
    }

    private void prune(long consumerSequence) throws IOException {
        List<Snapshot> all = list();
        Snapshot neededByConsumer = null;
        for (Snapshot s : all) if (s.sequence() <= consumerSequence) neededByConsumer = s;
        for (int i = 0; i < all.size() - keep; i++) {
            if (all.get(i) != neededByConsumer) Files.deleteIfExists(all.get(i).path());
        }
    }

    // ----------------------------------------------------------------------------------------- read side

    /** Complete snapshots, oldest first (ignores leftover .tmp files from a crash mid-write). */
    public List<Snapshot> list() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            List<Snapshot> out = new ArrayList<>();
            files.filter(p -> p.getFileName().toString().matches("snapshot-\\d{20}\\.bin"))
                    .forEach(p -> {
                        String n = p.getFileName().toString();
                        out.add(new Snapshot(p, Long.parseLong(n.substring(9, 29))));
                    });
            out.sort(Comparator.comparingLong(Snapshot::sequence));
            return out;
        }
    }

    /**
     * Restore the newest snapshot that passes its checksum into an empty engine, falling back to older ones.
     *
     * @return the snapshot used, or empty if there is none (start from an empty engine)
     */
    public Optional<Snapshot> restoreLatest(MatchingEngine engine) throws IOException {
        return restoreLatest(engine, Long.MAX_VALUE);
    }

    /** Like {@link #restoreLatest(MatchingEngine)}, ignoring snapshots taken after {@code maxSequence}. */
    public Optional<Snapshot> restoreLatest(MatchingEngine engine, long maxSequence) throws IOException {
        List<Snapshot> all = list();
        for (int i = all.size() - 1; i >= 0; i--) {
            if (all.get(i).sequence() > maxSequence) continue;
            byte[] data = Files.readAllBytes(all.get(i).path());
            if (valid(data)) {
                restore(data, engine);
                return Optional.of(all.get(i));
            }
            System.err.println("snapshot " + all.get(i).path() + " failed its checksum, trying an older one");
        }
        return Optional.empty();
    }

    static boolean valid(byte[] data) {
        if (data.length < 8) return false;
        CRC32C crc = new CRC32C();
        crc.update(data, 0, data.length - 4);
        return (int) crc.getValue() == ByteBuffer.wrap(data, data.length - 4, 4).getInt();
    }

    public static void restore(byte[] data, MatchingEngine engine) throws IOException {
        if (!valid(data)) throw new IOException("snapshot checksum mismatch");
        DataInputStream in = new DataInputStream(new java.io.ByteArrayInputStream(data, 0, data.length - 4));
        if (in.readInt() != MAGIC) throw new IOException("not a snapshot");
        int version = in.readInt();
        if (version != VERSION) throw new IOException("unsupported snapshot version " + version);
        long lastSequence = in.readLong();
        long lastTradeId = in.readLong();
        long maxOrderId = in.readLong();
        int books = in.readInt();
        for (int b = 0; b < books; b++) {
            int symbolId = in.readInt();
            int orders = in.readInt();
            OrderBook book = engine.book(symbolId);
            if (book == null) throw new IOException("snapshot has symbol " + symbolId + " that is not configured");
            for (int i = 0; i < orders; i++) {
                long id = in.readLong();
                long account = in.readLong();
                Side side = Side.of(in.readByte());
                long price = in.readLong();
                long qty = in.readLong();
                long remaining = in.readLong();
                long priorityTime = in.readLong();
                book.restore(id, account, side, price, qty, remaining, priorityTime);
            }
        }
        engine.restoreCounters(lastSequence, lastTradeId, maxOrderId);
    }
}
