package com.exchange.core.engine;

import com.exchange.core.book.OrderBook;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.domain.Command;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.util.IdSequence;
import com.exchange.core.util.OrderPool;

import java.util.Collection;
import java.util.List;

/**
 * Routes commands to the right {@link OrderBook}. A pure, deterministic state machine:
 * the same sequence of commands always produces the same events and the same final state.
 * That property is what makes journal replay (crash recovery) and the differential tests possible,
 * so nothing in here may read the clock, use randomness or depend on hash iteration order.
 */
public final class MatchingEngine {
    private final OrderBook[] books;
    private final SymbolConfig[] configs;
    private final IdSequence tradeIds = new IdSequence(0);
    private final OrderPool pool;
    private ExecutionListener listener;
    private long lastSequence;
    private long maxOrderId;

    public MatchingEngine(Collection<SymbolConfig> symbols, int poolSize, ExecutionListener listener) {
        int maxId = symbols.stream().mapToInt(SymbolConfig::symbolId).max().orElse(-1);
        this.books = new OrderBook[maxId + 1];
        this.configs = new SymbolConfig[maxId + 1];
        this.pool = new OrderPool(poolSize);
        this.listener = listener;
        int perBook = Math.max(1024, poolSize / Math.max(1, symbols.size()));
        for (SymbolConfig s : symbols) {
            if (books[s.symbolId()] != null) throw new IllegalArgumentException("duplicate symbol " + s);
            books[s.symbolId()] = new OrderBook(s, pool, tradeIds, perBook);
            configs[s.symbolId()] = s;
        }
    }

    public MatchingEngine(List<SymbolConfig> symbols, ExecutionListener listener) {
        this(symbols, 1 << 16, listener);
    }

    public void setListener(ExecutionListener listener) {
        this.listener = listener;
    }

    public void onCommand(Command c) {
        if (c.type == com.exchange.core.domain.CommandType.SNAPSHOT) {
            return; // handled by EngineProcessor, never reaches the books
        }
        lastSequence = c.sequence;
        if (c.type == com.exchange.core.domain.CommandType.NEW_ORDER && c.orderId > maxOrderId) {
            maxOrderId = c.orderId;
        }
        OrderBook book = book(c.symbolId);
        if (book == null) {
            listener.onRejected(c.sequence, c.orderId, c.symbolId, RejectReason.UNKNOWN_SYMBOL);
            return;
        }
        switch (c.type) {
            case NEW_ORDER -> book.newOrder(c.sequence, c.orderId, c.accountId, c.side, c.orderType, c.price,
                    c.quantity, listener);
            case CANCEL_ORDER -> book.cancel(c.sequence, c.orderId, listener);
            case MODIFY_ORDER -> book.modify(c.sequence, c.orderId, c.price, c.quantity, listener);
            default -> throw new IllegalArgumentException("unexpected " + c.type);
        }
    }

    public OrderBook book(int symbolId) {
        return symbolId >= 0 && symbolId < books.length ? books[symbolId] : null;
    }

    public List<OrderBook> books() {
        return java.util.Arrays.stream(books).filter(java.util.Objects::nonNull).toList();
    }

    public List<SymbolConfig> symbols() {
        return java.util.Arrays.stream(configs).filter(java.util.Objects::nonNull).toList();
    }

    public long lastSequence() {
        return lastSequence;
    }

    public long lastTradeId() {
        return tradeIds.last();
    }

    /** Highest order id ever submitted; a restarted gateway continues numbering above it. */
    public long maxOrderId() {
        return maxOrderId;
    }

    /** Restore counters from a snapshot. */
    public void restoreCounters(long lastSequence, long lastTradeId, long maxOrderId) {
        this.lastSequence = lastSequence;
        this.tradeIds.reset(lastTradeId);
        this.maxOrderId = maxOrderId;
    }

    public OrderPool pool() {
        return pool;
    }

    /** Canonical dump of every book plus counters. Equal dumps mean equal engine state. */
    public String dump() {
        StringBuilder sb = new StringBuilder();
        sb.append("seq=").append(lastSequence).append(" lastTrade=").append(tradeIds.last())
                .append(" maxOrderId=").append(maxOrderId).append('\n');
        for (OrderBook b : books()) {
            sb.append('#').append(b.config().symbol()).append('\n').append(b.dump());
        }
        return sb.toString();
    }
}
