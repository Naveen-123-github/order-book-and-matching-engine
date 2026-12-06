package com.exchange.core.testkit;

import com.exchange.core.book.SymbolConfig;
import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.Command;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.ExecutionListener;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * The slowest, most obviously correct matching engine we could write: every book is a plain list,
 * and every match scans the whole list for the best price, then the earliest arrival.
 * It exists only to check the fast engine. If both agree on millions of random commands, the fast
 * data structures are very likely right.
 */
public final class ReferenceEngine {

    static final class RefOrder {
        long id, account, price, quantity, remaining, priorityTime;
        Side side;
        OrderType type;
    }

    private final Map<Integer, SymbolConfig> configs = new HashMap<>();
    private final Map<Integer, List<RefOrder>> books = new HashMap<>();
    private final ExecutionListener out;
    private long tradeId;

    public ReferenceEngine(List<SymbolConfig> symbols, ExecutionListener out) {
        this.out = out;
        for (SymbolConfig s : symbols) {
            configs.put(s.symbolId(), s);
            books.put(s.symbolId(), new ArrayList<>());
        }
    }

    public void onCommand(Command c) {
        SymbolConfig cfg = configs.get(c.symbolId);
        if (cfg == null) {
            out.onRejected(c.sequence, c.orderId, c.symbolId, RejectReason.UNKNOWN_SYMBOL);
            return;
        }
        List<RefOrder> book = books.get(c.symbolId);
        switch (c.type) {
            case NEW_ORDER -> newOrder(cfg, book, c);
            case CANCEL_ORDER -> cancel(cfg, book, c);
            case MODIFY_ORDER -> modify(cfg, book, c);
        }
    }

    private static RefOrder find(List<RefOrder> book, long id) {
        for (RefOrder o : book) if (o.id == id) return o;
        return null;
    }

    private static RejectReason priceProblem(SymbolConfig cfg, long price) {
        if (price <= 0) return RejectReason.INVALID_PRICE;
        if (!cfg.inBand(price)) return RejectReason.PRICE_OUT_OF_BAND;
        return null;
    }

    private void newOrder(SymbolConfig cfg, List<RefOrder> book, Command c) {
        int sym = cfg.symbolId();
        if (c.orderId <= 0) { out.onRejected(c.sequence, c.orderId, sym, RejectReason.INVALID_ORDER_ID); return; }
        if (c.quantity <= 0) { out.onRejected(c.sequence, c.orderId, sym, RejectReason.INVALID_QUANTITY); return; }
        long price = c.price;
        if (c.orderType != OrderType.MARKET) {
            RejectReason r = priceProblem(cfg, price);
            if (r != null) { out.onRejected(c.sequence, c.orderId, sym, r); return; }
        } else {
            price = 0;
        }
        if (find(book, c.orderId) != null) {
            out.onRejected(c.sequence, c.orderId, sym, RejectReason.DUPLICATE_ORDER_ID);
            return;
        }
        out.onAccepted(c.sequence, c.orderId, c.accountId, sym, c.side, price, c.quantity);
        RefOrder o = new RefOrder();
        o.id = c.orderId; o.account = c.accountId; o.side = c.side; o.type = c.orderType;
        o.price = price; o.quantity = c.quantity; o.remaining = c.quantity; o.priorityTime = c.sequence;
        if (o.type == OrderType.FOK) {
            long available = book.stream().filter(m -> m.side != o.side && crosses(o, m.price))
                    .mapToLong(m -> m.remaining).sum();
            if (available < o.quantity) {
                out.onCanceled(c.sequence, o.id, sym, o.quantity, CancelReason.FOK_NOT_FILLABLE);
                return;
            }
        }
        enter(sym, book, o, c.sequence);
    }

    private void cancel(SymbolConfig cfg, List<RefOrder> book, Command c) {
        RefOrder o = find(book, c.orderId);
        if (o == null) { out.onRejected(c.sequence, c.orderId, cfg.symbolId(), RejectReason.UNKNOWN_ORDER); return; }
        book.remove(o);
        out.onCanceled(c.sequence, o.id, cfg.symbolId(), o.remaining, CancelReason.USER);
    }

    private void modify(SymbolConfig cfg, List<RefOrder> book, Command c) {
        int sym = cfg.symbolId();
        RefOrder o = find(book, c.orderId);
        if (o == null) { out.onRejected(c.sequence, c.orderId, sym, RejectReason.UNKNOWN_ORDER); return; }
        if (c.quantity <= 0) { out.onRejected(c.sequence, c.orderId, sym, RejectReason.INVALID_QUANTITY); return; }
        RejectReason r = priceProblem(cfg, c.price);
        if (r != null) { out.onRejected(c.sequence, c.orderId, sym, r); return; }
        if (c.price == o.price && c.quantity <= o.remaining) {
            o.quantity -= o.remaining - c.quantity;
            o.remaining = c.quantity;
            out.onModified(c.sequence, o.id, sym, o.price, o.remaining);
            return;
        }
        book.remove(o);
        out.onCanceled(c.sequence, o.id, sym, o.remaining, CancelReason.REPLACED);
        out.onAccepted(c.sequence, o.id, o.account, sym, o.side, c.price, c.quantity);
        o.type = OrderType.LIMIT; o.price = c.price; o.quantity = c.quantity; o.remaining = c.quantity;
        o.priorityTime = c.sequence;
        enter(sym, book, o, c.sequence);
    }

    private static boolean crosses(RefOrder taker, long bookPrice) {
        if (taker.type == OrderType.MARKET) return true;
        return taker.side == Side.BUY ? taker.price >= bookPrice : taker.price <= bookPrice;
    }

    private void enter(int sym, List<RefOrder> book, RefOrder taker, long seq) {
        while (taker.remaining > 0) {
            RefOrder best = null;
            for (RefOrder m : book) {
                if (m.side == taker.side || !crosses(taker, m.price)) continue;
                if (best == null || better(m, best)) best = m;
            }
            if (best == null) break;
            long q = Math.min(taker.remaining, best.remaining);
            taker.remaining -= q;
            best.remaining -= q;
            RefOrder buy = taker.side == Side.BUY ? taker : best;
            RefOrder sell = taker.side == Side.BUY ? best : taker;
            out.onTrade(seq, ++tradeId, sym, best.price, q, taker.side, buy.id, buy.account, sell.id, sell.account,
                    buy.remaining, sell.remaining);
            if (best.remaining == 0) book.remove(best);
        }
        if (taker.remaining > 0) {
            if (taker.type == OrderType.LIMIT) {
                book.add(taker);
            } else {
                out.onCanceled(seq, taker.id, sym, taker.remaining, CancelReason.UNFILLED_REMAINDER);
            }
        }
    }

    /** Is resting order a better (higher priority) than b? Better price first, then earlier time. */
    private static boolean better(RefOrder a, RefOrder b) {
        if (a.price != b.price) return a.side == Side.BUY ? a.price > b.price : a.price < b.price;
        return a.priorityTime < b.priorityTime;
    }

    /** Same format as {@code OrderBook.dump()}. */
    public String dump(int symbolId) {
        StringBuilder sb = new StringBuilder();
        for (Side side : Side.values()) {
            sb.append(side == Side.BUY ? "B" : "S");
            Comparator<Long> priceOrder = side == Side.BUY ? Comparator.reverseOrder() : Comparator.naturalOrder();
            TreeMap<Long, List<RefOrder>> levels = books.get(symbolId).stream()
                    .filter(o -> o.side == side)
                    .collect(Collectors.groupingBy(o -> o.price, () -> new TreeMap<>(priceOrder), Collectors.toList()));
            levels.forEach((price, list) -> {
                list.sort(Comparator.comparingLong(o -> o.priorityTime));
                sb.append(' ').append(price).append(':');
                long total = 0;
                for (RefOrder o : list) {
                    sb.append(' ').append(o.id).append('x').append(o.remaining);
                    total += o.remaining;
                }
                sb.append(" (").append(total).append(") |");
            });
            sb.append('\n');
        }
        return sb.toString();
    }
}
