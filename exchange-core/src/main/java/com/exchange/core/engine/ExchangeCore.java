package com.exchange.core.engine;

import com.exchange.core.concurrent.ConsumerThread;
import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.concurrent.MpscRingBuffer;
import com.exchange.core.concurrent.RingBuffer;
import com.exchange.core.concurrent.SpscRingBuffer;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.Command;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.Side;
import com.exchange.core.journal.Journal;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Wires the threads together:
 *
 * <pre>
 *  producers (gateway, REST)          engine thread                      dispatcher thread
 *  ------------------------   MPSC   -------------------------   SPSC    ---------------------------
 *  claim slot, fill, publish  ====>  sequence, journal, match  ======>  fan out to subscribers:
 *                                    commit batch, publish                responses, persistence,
 *                                                                         market data, metrics
 * </pre>
 *
 * Every piece of mutable engine state is touched by the engine thread only. Threads communicate only
 * through the two ring buffers, so there are no locks anywhere on this path.
 */
public final class ExchangeCore implements AutoCloseable {

    public record Config(int inputCapacity, int outputCapacity, int batchLimit, WaitStrategy engineWait,
                         WaitStrategy dispatcherWait) {
        public static Config defaults() {
            return new Config(1 << 16, 1 << 18, 1024, WaitStrategy.YIELDING, WaitStrategy.YIELDING);
        }
    }

    private final MatchingEngine engine;
    private final MpscRingBuffer<Command> input;
    private final SpscRingBuffer<EngineEvent> output;
    private final EngineProcessor processor;
    private final ConsumerThread<Command> engineThread;
    private final ConsumerThread<EngineEvent> dispatcherThread;
    private final List<EventHandler<EngineEvent>> subscribers = new CopyOnWriteArrayList<>();
    private final WaitStrategy producerWait;
    private volatile Throwable failure;
    private volatile long dispatchedSequence;

    public ExchangeCore(MatchingEngine engine, Journal journal, long lastSequence, Config config) {
        this.engine = engine;
        this.input = new MpscRingBuffer<>(config.inputCapacity(), Command::new);
        this.output = new SpscRingBuffer<>(config.outputCapacity(), EngineEvent::new);
        this.processor = new EngineProcessor(engine, journal, lastSequence);
        this.producerWait = config.engineWait();
        Consumer<Throwable> fail = t -> {
            failure = t;
            System.err.println("exchange thread failed: " + t);
            t.printStackTrace();
        };
        this.dispatcherThread = new ConsumerThread<>("dispatcher", output, this::dispatch, config.dispatcherWait(),
                config.batchLimit(), null, fail);
        OutputPublisher publisher = new OutputPublisher(output, config.engineWait(), processor::commit,
                dispatcherThread::isRunning);
        processor.setPublisher(publisher);
        this.engineThread = new ConsumerThread<>("engine", input, processor, config.engineWait(),
                config.batchLimit(), null, fail);
        this.dispatchedSequence = lastSequence;
    }

    private void dispatch(EngineEvent event, long ringSeq, boolean endOfBatch) throws Exception {
        for (EventHandler<EngineEvent> s : subscribers) {
            s.onEvent(event, event.sequence, endOfBatch);
        }
        if (endOfBatch) {
            dispatchedSequence = event.sequence;
        }
    }

    /** Subscribers run on the dispatcher thread, in event order. They must be fast or hand off work. */
    public ExchangeCore subscribe(EventHandler<EngineEvent> subscriber) {
        subscribers.add(subscriber);
        return this;
    }

    public ExchangeCore start() {
        dispatcherThread.start();
        engineThread.start();
        return this;
    }

    // --------------------------------------------------------------------------------------------- producers

    /** Claim an input slot, spinning while the queue is full (backpressure on the caller). */
    private long claim() {
        long seq;
        int idle = 0;
        while ((seq = input.tryClaim()) < 0) {
            checkHealthy();
            idle = producerWait.idle(idle);
        }
        return seq;
    }

    public void submitNewOrder(long orderId, long accountId, int symbolId, Side side, OrderType type, long price,
                               long quantity) {
        long seq = claim();
        Command c = input.get(seq);
        c.newOrder(orderId, accountId, symbolId, side, type, price, quantity);
        c.ingressNanos = System.nanoTime();
        input.publish(seq);
    }

    public void submitCancel(long orderId, int symbolId) {
        long seq = claim();
        Command c = input.get(seq);
        c.cancel(orderId, symbolId);
        c.ingressNanos = System.nanoTime();
        input.publish(seq);
    }

    public void submitModify(long orderId, int symbolId, long newPrice, long newQuantity) {
        long seq = claim();
        Command c = input.get(seq);
        c.modify(orderId, symbolId, newPrice, newQuantity);
        c.ingressNanos = System.nanoTime();
        input.publish(seq);
    }

    // Non-blocking variants for I/O threads: return false instead of waiting when the input ring is full, so a
    // network thread can stop reading (and let TCP flow control push back) rather than block every connection.

    public boolean trySubmitNewOrder(long orderId, long accountId, int symbolId, Side side, OrderType type, long price,
                                     long quantity) {
        long seq = input.tryClaim();
        if (seq < 0) return false;
        Command c = input.get(seq);
        c.newOrder(orderId, accountId, symbolId, side, type, price, quantity);
        c.ingressNanos = System.nanoTime();
        input.publish(seq);
        return true;
    }

    public boolean trySubmitCancel(long orderId, int symbolId) {
        long seq = input.tryClaim();
        if (seq < 0) return false;
        Command c = input.get(seq);
        c.cancel(orderId, symbolId);
        c.ingressNanos = System.nanoTime();
        input.publish(seq);
        return true;
    }

    public boolean trySubmitModify(long orderId, int symbolId, long newPrice, long newQuantity) {
        long seq = input.tryClaim();
        if (seq < 0) return false;
        Command c = input.get(seq);
        c.modify(orderId, symbolId, newPrice, newQuantity);
        c.ingressNanos = System.nanoTime();
        input.publish(seq);
        return true;
    }

    /**
     * Ask the engine thread to snapshot after everything submitted so far. The handler runs on the engine
     * thread; see {@link com.exchange.core.snapshot.SnapshotWriter}.
     */
    public void requestSnapshot() {
        long seq = claim();
        input.get(seq).snapshot();
        input.publish(seq);
    }

    public ExchangeCore onSnapshot(java.util.function.Consumer<MatchingEngine> handler) {
        processor.setSnapshotHandler(handler);
        return this;
    }

    /** Copy a prepared command (e.g. from a replay file). */
    public void submit(Command command) {
        long seq = claim();
        Command c = input.get(seq);
        c.copyFrom(command);
        if (c.ingressNanos == 0) c.ingressNanos = System.nanoTime();
        input.publish(seq);
    }

    // --------------------------------------------------------------------------------------------- status

    private void checkHealthy() {
        if (failure != null) throw new IllegalStateException("exchange core failed", failure);
    }

    public Throwable failure() {
        return failure;
    }

    /** Highest engine sequence whose events have been handed to every subscriber. */
    public long dispatchedSequence() {
        return dispatchedSequence;
    }

    public long processedSequence() {
        return processor.lastSequence();
    }

    /**
     * Wait until everything submitted so far has been matched and dispatched. For tests and orderly
     * shutdown, not for the hot path.
     */
    public void awaitQuiescent(long timeoutMillis) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            checkHealthy();
            if (input.size() == 0 && output.size() == 0 && dispatchedSequence >= processor.lastSequence()) {
                // re-check after a moment to avoid catching an in-flight batch between the two rings
                Thread.sleep(2);
                if (input.size() == 0 && output.size() == 0 && dispatchedSequence >= processor.lastSequence()) {
                    return;
                }
            }
            Thread.sleep(1);
        }
        throw new IllegalStateException("not quiescent after " + timeoutMillis + " ms: input=" + input.size()
                + " output=" + output.size() + " dispatched=" + dispatchedSequence + " processed="
                + processor.lastSequence());
    }

    public MatchingEngine engine() {
        return engine;
    }

    public EngineProcessor processor() {
        return processor;
    }

    public RingBuffer<Command> inputRing() {
        return input;
    }

    public long inputQueueDepth() {
        return input.size();
    }

    public long outputQueueDepth() {
        return output.size();
    }

    @Override
    public void close() {
        engineThread.close();
        dispatcherThread.close();
    }
}
