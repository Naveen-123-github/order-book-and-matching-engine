package com.exchange.core.journal;

import java.io.IOException;

/** Damage that is not a torn tail: a gap in sequences or a bad record before the end. Needs a human. */
public class JournalCorruptedException extends IOException {
    public JournalCorruptedException(String message) {
        super(message);
    }
}
