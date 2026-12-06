package com.exchange.core.journal;

import com.exchange.core.domain.Command;

import java.io.IOException;

/**
 * Write-ahead log of input commands. The engine is deterministic, so the log of inputs is enough to rebuild
 * every book after a crash: we do not need to log the outputs.
 */
public interface Journal extends AutoCloseable {

    /** Buffer one command. It is not durable until {@link #commit()} returns. */
    void append(Command command) throws IOException;

    /** Make every appended command durable according to the journal's sync policy. */
    void commit() throws IOException;

    /** Highest sequence number made durable so far. */
    long committedSequence();

    @Override
    void close() throws IOException;

    Journal NONE = new Journal() {
        private long last;
        public void append(Command c) { last = c.sequence; }
        public void commit() { }
        public long committedSequence() { return last; }
        public void close() { }
    };
}
