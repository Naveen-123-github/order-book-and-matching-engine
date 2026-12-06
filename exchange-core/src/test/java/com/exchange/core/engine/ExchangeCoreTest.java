package com.exchange.core.engine;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.Command;
import com.exchange.core.journal.Journal;
import com.exchange.core.testkit.RandomCommands;
import com.exchange.core.testkit.RecordingListener;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Putting the engine behind ring buffers and threads must not change a single output event. */
class ExchangeCoreTest {

    @Test
    void threadedPipelineProducesSameEventsAsDirectCalls() throws Exception {
        List<SymbolConfig> symbols = List.of(new SymbolConfig(0, "AAA", 900, 1_100, BookType.TREE),
                new SymbolConfig(1, "BBB", 900, 1_100, BookType.ARRAY));
        int n = 300_000;
        List<Command> commands = new ArrayList<>(n);
        RandomCommands gen = new RandomCommands(7, 2, 1_000);
        for (int i = 0; i < n; i++) commands.add(gen.next(new Command()));

        RecordingListener direct = new RecordingListener();
        MatchingEngine directEngine = new MatchingEngine(symbols, 1 << 12, direct);
        commands.forEach(directEngine::onCommand);

        RecordingListener viaRings = new RecordingListener();
        // tiny rings so the full/backpressure paths are exercised many times
        ExchangeCore.Config config = new ExchangeCore.Config(64, 128, 32, WaitStrategy.YIELDING, WaitStrategy.YIELDING);
        try (ExchangeCore core = new ExchangeCore(new MatchingEngine(symbols, 1 << 12, ExecutionListener.NO_OP),
                Journal.NONE, 0, config)) {
            core.subscribe(new EventToListener(viaRings)).start();
            for (Command c : commands) {
                core.submit(c); // the sequence is reassigned by the engine thread in the same order
            }
            core.awaitQuiescent(30_000);
            assertEquals(n, core.processedSequence());
        }
        assertEquals(direct.events.size(), viaRings.events.size());
        assertEquals(direct.events, viaRings.events);
    }

    /** Adapts dispatched EngineEvents back to ExecutionListener calls, for comparison. */
    static final class EventToListener implements com.exchange.core.concurrent.EventHandler<EngineEvent> {
        private final ExecutionListener l;

        EventToListener(ExecutionListener l) {
            this.l = l;
        }

        @Override
        public void onEvent(EngineEvent e, long seq, boolean end) {
            switch (e.type) {
                case ACCEPTED -> l.onAccepted(e.sequence, e.orderId, e.accountId, e.symbolId, e.side, e.price, e.quantity);
                case REJECTED -> l.onRejected(e.sequence, e.orderId, e.symbolId, e.rejectReason);
                case TRADE -> l.onTrade(e.sequence, e.tradeId, e.symbolId, e.price, e.quantity, e.aggressorSide,
                        e.buyOrderId, e.buyAccountId, e.sellOrderId, e.sellAccountId, e.buyRemaining, e.sellRemaining);
                case CANCELED -> l.onCanceled(e.sequence, e.orderId, e.symbolId, e.quantity, e.cancelReason);
                case MODIFIED -> l.onModified(e.sequence, e.orderId, e.symbolId, e.price, e.quantity);
            }
        }
    }
}
