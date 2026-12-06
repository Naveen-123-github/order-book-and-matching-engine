package com.exchange.bench;

import com.exchange.core.journal.FileChannelJournal;
import com.exchange.core.journal.Journal;
import com.exchange.core.journal.MappedJournal;
import com.exchange.core.journal.SyncPolicy;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Builds the journal named on the command line, e.g. {@code channel-batch}, {@code mmap-none},
 * {@code channel-every_command}, writing into a fresh temporary directory (or {@code --journal-dir}).
 */
final class JournalFactory {
    private JournalFactory() {
    }

    static Journal create(String spec) throws Exception {
        if (spec.equals("none")) return Journal.NONE;
        String[] parts = spec.split("-", 2);
        SyncPolicy policy = SyncPolicy.valueOf(parts[1].toUpperCase());
        Path dir = Files.createTempDirectory(Path.of(System.getProperty("journal.dir", "/tmp")), "journal-bench");
        dir.toFile().deleteOnExit();
        return switch (parts[0]) {
            case "channel" -> new FileChannelJournal(dir, 256L << 20, policy, 0);
            case "mmap" -> new MappedJournal(dir, 256 << 20, policy, 0);
            default -> throw new IllegalArgumentException("unknown journal: " + spec);
        };
    }
}
