package com.exchange.core.engine;

import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.concurrent.PaddedSequence;
import com.exchange.core.domain.Command;
import com.exchange.core.journal.Journal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.function.Consumer;

/**
 * Runs on the engine thread for every input command. In order:
 * <ol>
 *   <li><b>sequence</b> it: one global order of all inputs, the engine's single source of truth</li>
 *   <li><b>journal</b> it (write-ahead: the log entry exists before the state changes)</li>
 *   <li><b>match</b> it</li>
 *   <li>at the end of a batch, <b>commit</b> the journal (one fsync for the whole batch = group commit) and only
 *       then <b>publish</b> the outputs</li>
 * </ol>
 */
public final class EngineProcessor implements EventHandler<Command> {
    private final MatchingEngine engine;
    private final Journal journal;
    private OutputPublisher publisher;
    private long lastSequence;
    /** lastSequence as of the last commit, published for other threads (release/acquire). */
    private final PaddedSequence committedSequence;
    private long commands;
    private long batches;
    private Consumer<MatchingEngine> snapshotHandler;

    public EngineProcessor(MatchingEngine engine, Journal journal, long lastSequence) {
        this.engine = engine;
        this.journal = journal;
        this.lastSequence = lastSequence;
        this.committedSequence = new PaddedSequence(lastSequence);
    }

    void setPublisher(OutputPublisher publisher) {
        this.publisher = publisher;
        engine.setListener(publisher);
    }

    /** Called on the engine thread at a snapshot point; must only read engine state, quickly. */
    void setSnapshotHandler(Consumer<MatchingEngine> handler) {
        this.snapshotHandler = handler;
    }

    @Override
    public void onEvent(Command cmd, long ringSequence, boolean endOfBatch) throws IOException {
        if (cmd.type == com.exchange.core.domain.CommandType.SNAPSHOT) {
            commit(); // everything before the snapshot point is durable and published
            if (snapshotHandler != null) snapshotHandler.accept(engine);
            return;
        }
        cmd.sequence = ++lastSequence;
        journal.append(cmd);
        publisher.currentIngressNanos = cmd.ingressNanos;
        engine.onCommand(cmd);
        commands++;
        if (endOfBatch) {
            commit();
        }
    }

    /** Make the batch durable, then let the outputs go. */
    void commit() {
        try {
            journal.commit();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        publisher.publishPending();
        committedSequence.setRelease(lastSequence);
        batches++;
    }

    /** Safe to call from any thread: the last sequence whose batch has been committed. */
    public long lastSequence() {
        return committedSequence.getAcquire();
    }

    public long commandsProcessed() {
        return commands;
    }

    /** Average commands per journal commit: how much group commit is amortising. */
    public double averageBatchSize() {
        return batches == 0 ? 0 : (double) commands / batches;
    }
}
