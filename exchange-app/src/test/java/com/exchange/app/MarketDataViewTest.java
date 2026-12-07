package com.exchange.app;

import com.exchange.core.book.OrderBook;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.domain.Command;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.sim.OrderFlowGenerator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The view is rebuilt purely from events; at every batch boundary it must equal the engine's real books. */
class MarketDataViewTest {
    static final List<SymbolConfig> SYMBOLS = AppConfig.DEFAULT_SYMBOLS;
    static final int DEPTH = 100_000; // compare every level, not just the top

    @Test
    void levelsBuiltFromEventsEqualTheEnginesBooks() {
        MarketDataView view = new MarketDataView(SYMBOLS, DEPTH);
        MatchingEngine engine = new MatchingEngine(SYMBOLS, 1 << 16, new EventAdapter(view, -1));
        view.initialiseFrom(engine);
        OrderFlowGenerator gen = new OrderFlowGenerator(42, SYMBOLS.size(), 100_000, 50, 1);
        Command c = new Command();
        for (int i = 1; i <= 100_000; i++) {
            engine.onCommand(gen.next(c).withSeq(i));
            if (i % 10_000 == 0) assertSame(engine, view);
        }
        assertTrue(engine.lastTradeId() > 1_000, "flow should trade");
        assertTrue(view.restingOrders() > 1_000, "and leave orders resting");
    }

    @Test
    void aViewSeededFromARecoveredEngineStaysInStep() {
        MatchingEngine engine = new MatchingEngine(SYMBOLS, 1 << 16, ExecutionListener.NO_OP);
        OrderFlowGenerator gen = new OrderFlowGenerator(7, SYMBOLS.size(), 100_000, 50, 1);
        Command c = new Command();
        int i = 1;
        for (; i <= 30_000; i++) engine.onCommand(gen.next(c).withSeq(i)); // "before the restart"
        MarketDataView view = new MarketDataView(SYMBOLS, DEPTH);
        view.initialiseFrom(engine);
        assertSame(engine, view);
        engine.setListener(new EventAdapter(view, -1));
        for (; i <= 60_000; i++) engine.onCommand(gen.next(c).withSeq(i));
        assertSame(engine, view);
    }

    private static void assertSame(MatchingEngine engine, MarketDataView view) {
        int resting = 0;
        for (SymbolConfig s : SYMBOLS) {
            OrderBook book = engine.book(s.symbolId());
            MarketDataView.Snapshot snap = view.snapshot(s.symbol());
            for (Side side : Side.values()) {
                TreeMap<Long, long[]> levels = new TreeMap<>(side == Side.BUY ? Collections.reverseOrder() : null);
                book.forEachOrder(side, o -> {
                    long[] l = levels.computeIfAbsent(o.price, k -> new long[2]);
                    l[0] += o.remaining;
                    l[1]++;
                });
                List<MarketDataView.Level> expected = new ArrayList<>();
                for (Map.Entry<Long, long[]> e : levels.entrySet()) {
                    expected.add(new MarketDataView.Level(e.getKey(), e.getValue()[0], (int) e.getValue()[1]));
                    resting += (int) e.getValue()[1];
                }
                assertEquals(expected, side == Side.BUY ? snap.bids() : snap.asks(), s.symbol() + " " + side);
            }
        }
        assertEquals(resting, view.restingOrders());
    }
}
