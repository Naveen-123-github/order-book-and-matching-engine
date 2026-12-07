package com.exchange.app;

import com.exchange.core.book.OrderBook;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.EngineEvent;
import com.exchange.core.engine.MatchingEngine;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * A copy of the order books, aggregated by price (L2), rebuilt from execution events on the dispatcher thread.
 *
 * <p>Why not just read the engine's books from an HTTP thread? The engine thread is their only writer and uses
 * no locks; reading them from another thread is a data race (torn reads, levels changing mid-iteration). Instead,
 * like an exchange's market-data feed handler, we follow the event stream:
 * ACCEPTED adds an order, TRADE and CANCELED take quantity away, MODIFIED changes it. Takers that trade
 * immediately appear for an instant and are removed by their own trades in the same batch, so we only publish at
 * the end of a batch.
 *
 * <p>Publication is copy-on-write: the dispatcher builds immutable {@link Snapshot} objects and swaps them into
 * a volatile field. Readers (HTTP, WebSocket) see a complete, consistent snapshot without any locking.
 */
public final class MarketDataView implements EventHandler<EngineEvent> {
    public record Level(long price, long quantity, int orders) {
    }

    public record Trade(long tradeId, long price, long quantity, String aggressor, long sequence) {
    }

    public record Snapshot(String symbol, long sequence, List<Level> bids, List<Level> asks, List<Trade> trades,
                           long lastPrice, long volume) {
    }

    private static final class LiveOrder {
        final int symbolId;
        final Side side;
        long price;
        long remaining;

        LiveOrder(int symbolId, Side side, long price, long remaining) {
            this.symbolId = symbolId;
            this.side = side;
            this.price = price;
            this.remaining = remaining;
        }
    }

    private static final class SymbolState {
        final SymbolConfig config;
        final TreeMap<Long, long[]> bids = new TreeMap<>(Collections.reverseOrder()); // price -> {qty, orders}
        final TreeMap<Long, long[]> asks = new TreeMap<>();
        final ArrayDeque<Trade> tape = new ArrayDeque<>();
        long lastPrice;
        long volume;
        boolean changed = true;

        SymbolState(SymbolConfig config) {
            this.config = config;
        }

        TreeMap<Long, long[]> side(Side s) {
            return s == Side.BUY ? bids : asks;
        }
    }

    private final Map<Integer, SymbolState> states = new HashMap<>();
    private final Map<Long, LiveOrder> live = new HashMap<>();
    private volatile Map<String, Snapshot> published = Map.of();
    private volatile int restingOrders;
    private final int depth;
    private long lastSequence;

    public MarketDataView(List<SymbolConfig> symbols, int depth) {
        for (SymbolConfig s : symbols) states.put(s.symbolId(), new SymbolState(s));
        this.depth = depth;
    }

    /** Seed from the engine after recovery. Must run before the engine thread starts. */
    public void initialiseFrom(MatchingEngine engine) {
        for (OrderBook book : engine.books()) {
            for (Side side : Side.values()) {
                book.forEachOrder(side, o -> add(o.orderId, o.symbolId, o.side, o.price, o.remaining));
            }
        }
        lastSequence = engine.lastSequence();
        publish();
    }

    @Override
    public void onEvent(EngineEvent e, long seq, boolean endOfBatch) {
        lastSequence = e.sequence;
        switch (e.type) {
            case ACCEPTED -> add(e.orderId, e.symbolId, e.side, e.price, e.quantity);
            case TRADE -> {
                reduce(e.buyOrderId, e.quantity);
                reduce(e.sellOrderId, e.quantity);
                SymbolState st = states.get(e.symbolId);
                if (st != null) {
                    st.tape.addFirst(new Trade(e.tradeId, e.price, e.quantity, e.aggressorSide.name(), e.sequence));
                    if (st.tape.size() > 50) st.tape.removeLast();
                    st.lastPrice = e.price;
                    st.volume += e.quantity;
                }
            }
            case CANCELED -> {
                LiveOrder o = live.get(e.orderId);
                if (o != null) reduce(e.orderId, o.remaining);
            }
            case MODIFIED -> {
                LiveOrder o = live.get(e.orderId);
                if (o != null) reduce(e.orderId, o.remaining - e.quantity);
            }
            case REJECTED -> { }
        }
        if (endOfBatch) publish();
    }

    private void add(long orderId, int symbolId, Side side, long price, long qty) {
        SymbolState st = states.get(symbolId);
        if (st == null) return;
        live.put(orderId, new LiveOrder(symbolId, side, price, qty));
        long[] lvl = st.side(side).computeIfAbsent(price, p -> new long[2]);
        lvl[0] += qty;
        lvl[1]++;
        st.changed = true;
    }

    private void reduce(long orderId, long qty) {
        LiveOrder o = live.get(orderId);
        if (o == null || qty <= 0) return;
        SymbolState st = states.get(o.symbolId);
        TreeMap<Long, long[]> levels = st.side(o.side);
        long[] lvl = levels.get(o.price);
        o.remaining -= qty;
        if (lvl != null) {
            lvl[0] -= qty;
            if (o.remaining <= 0) lvl[1]--;
            if (lvl[1] <= 0 || lvl[0] <= 0) levels.remove(o.price);
        }
        if (o.remaining <= 0) live.remove(orderId);
        st.changed = true;
    }

    private void publish() {
        restingOrders = live.size();
        Map<String, Snapshot> next = new HashMap<>(published);
        boolean any = false;
        for (SymbolState st : states.values()) {
            if (!st.changed) continue;
            st.changed = false;
            any = true;
            next.put(st.config.symbol(), new Snapshot(st.config.symbol(), lastSequence, top(st.bids), top(st.asks),
                    List.copyOf(st.tape), st.lastPrice, st.volume));
        }
        if (any) published = Map.copyOf(next);
    }

    private List<Level> top(TreeMap<Long, long[]> side) {
        List<Level> out = new ArrayList<>(depth);
        for (Map.Entry<Long, long[]> e : side.entrySet()) {
            if (out.size() == depth) break;
            out.add(new Level(e.getKey(), e.getValue()[0], (int) e.getValue()[1]));
        }
        return out;
    }

    /** Safe from any thread. */
    /** Orders resting in all books, as of the last published batch. */
    public int restingOrders() {
        return restingOrders;
    }

    public Snapshot snapshot(String symbol) {
        return published.get(symbol);
    }

    public Map<String, Snapshot> all() {
        return published;
    }
}
