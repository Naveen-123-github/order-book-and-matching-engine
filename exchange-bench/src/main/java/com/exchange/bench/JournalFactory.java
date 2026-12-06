package com.exchange.bench;

import com.exchange.core.journal.Journal;

/** Builds the journal named on the command line. Phase 3 adds the file-backed journals. */
final class JournalFactory {
    private JournalFactory() {
    }

    static Journal create(String spec) throws Exception {
        if (spec.equals("none")) return Journal.NONE;
        throw new IllegalArgumentException("unknown journal: " + spec);
    }
}
