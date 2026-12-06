package com.exchange.core.book;

import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.Order;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.util.IdSequence;
import com.exchange.core.util.LongObjectHashMap;
import com.exchange.core.util.OrderPool;

import java.util.function.Consumer;

/**
 * Limit order book for one symbol with price-time priority matching.
 *
 * <pre>
 *   bids (PriceLevels, best = highest)         asks (PriceLevels, best = lowest)
 *   250 -> [o1 100] -> [o7 20]                 251 -> [o3 60]
 *   249 -> [o2 50]                             253 -> [o5 10] -> [o9 5]
 *
 *   orders: orderId -> Order   (O(1) cancel / modify)
 * </pre>
 *
 * Complexities (L = number of price levels on a side):
 * <ul>
 *   <li>add resting order: O(log L) tree / O(1) array, then O(1) append to the level's FIFO</li>
 *   <li>cancel: O(1) id lookup + O(1) unlink; O(log L) only if the level becomes empty (tree)</li>
 *   <li>match: O(1) per fill; O(log L) per emptied level</li>
 * </ul>
 * Single-threaded by design: exactly one thread owns a book ("single writer"), so no locks are needed.
 */
public final class OrderBook {
    private final SymbolConfig config;
    private final PriceLevels bids;
    private final PriceLevels asks;
    private final LongObjectHashMap<Order> orders;
    private final OrderPool pool;
    private final IdSequence tradeIds;

    public OrderBook(SymbolConfig config, OrderPool pool, IdSequence tradeIds, int expectedOrders) {
        this.config = config;
        this.pool = pool;
        this.tradeIds = tradeIds;
        this.orders = new LongObjectHashMap<>(expectedOrders);
        if (config.bookType() == BookType.ARRAY) {
            this.bids = new ArrayPriceLevels(Side.BUY, config.minPrice(), config.maxPrice());
            this.asks = new ArrayPriceLevels(Side.SELL, config.minPrice(), config.maxPrice());
        } else {
            this.bids = new TreeMapPriceLevels(Side.BUY);
            this.asks = new TreeMapPriceLevels(Side.SELL);
        }
    }

    public SymbolConfig config() {
        return config;
    }

    // ------------------------------------------------------------------------------------------------ commands

    public void newOrder(long seq, long orderId, long accountId, Side side, OrderType type, long price,
                         long quantity, ExecutionListener out) {
        int symbolId = config.symbolId();
        if (orderId <= 0) {
            out.onRejected(seq, orderId, symbolId, RejectReason.INVALID_ORDER_ID);
            return;
        }
        if (quantity <= 0) {
            out.onRejected(seq, orderId, symbolId, RejectReason.INVALID_QUANTITY);
            return;
        }
        if (type.hasLimitPrice()) {
            RejectReason r = validatePrice(price);
            if (r != null) {
                out.onRejected(seq, orderId, symbolId, r);
                return;
            }
        } else {
            price = 0; // a market order has no limit
        }
        if (orders.containsKey(orderId)) {
            out.onRejected(seq, orderId, symbolId, RejectReason.DUPLICATE_ORDER_ID);
            return;
        }
        out.onAccepted(seq, orderId, accountId, symbolId, side, price, quantity);

        if (type == OrderType.FOK && !canFillCompletely(side, price, quantity)) {
            out.onCanceled(seq, orderId, symbolId, quantity, CancelReason.FOK_NOT_FILLABLE);
            return;
        }

        Order taker = pool.acquire();
        taker.orderId = orderId;
        taker.accountId = accountId;
        taker.symbolId = symbolId;
        taker.side = side;
        taker.type = type;
        taker.price = price;
        taker.quantity = quantity;
        taker.remaining = quantity;
        taker.priorityTime = seq;
        enter(seq, taker, out);
    }

    public void cancel(long seq, long orderId, ExecutionListener out) {
        Order order = orders.get(orderId);
        if (order == null) {
            out.onRejected(seq, orderId, config.symbolId(), RejectReason.UNKNOWN_ORDER);
            return;
        }
        long remaining = order.remaining;
        unlink(order);
        out.onCanceled(seq, orderId, config.symbolId(), remaining, CancelReason.USER);
        pool.release(order);
    }

    /**
     * Change price and/or open quantity. Reducing quantity at the same price keeps the order's place in the
     * queue (it cannot hurt anyone behind it). Any other change is a cancel/replace: the order goes to the
     * back of the queue at the new price, and may trade immediately if the new price crosses.
     *
     * @param newQuantity the new open (remaining) quantity
     */
    public void modify(long seq, long orderId, long newPrice, long newQuantity, ExecutionListener out) {
        int symbolId = config.symbolId();
        Order order = orders.get(orderId);
        if (order == null) {
            out.onRejected(seq, orderId, symbolId, RejectReason.UNKNOWN_ORDER);
            return;
        }
        if (newQuantity <= 0) {
            out.onRejected(seq, orderId, symbolId, RejectReason.INVALID_QUANTITY);
            return;
        }
        RejectReason r = validatePrice(newPrice);
        if (r != null) {
            out.onRejected(seq, orderId, symbolId, r);
            return;
        }
        if (newPrice == order.price && newQuantity <= order.remaining) {
            order.level.reduce(order.remaining - newQuantity);
            order.quantity -= order.remaining - newQuantity;
            order.remaining = newQuantity;
            out.onModified(seq, orderId, symbolId, newPrice, newQuantity);
            return;
        }
        // cancel/replace, keeping the order id
        long oldRemaining = order.remaining;
        unlink(order);
        out.onCanceled(seq, orderId, symbolId, oldRemaining, CancelReason.REPLACED);
        out.onAccepted(seq, orderId, order.accountId, symbolId, order.side, newPrice, newQuantity);
        order.type = OrderType.LIMIT;
        order.price = newPrice;
        order.quantity = newQuantity;
        order.remaining = newQuantity;
        order.priorityTime = seq;
        enter(seq, order, out);
    }

    // ------------------------------------------------------------------------------------------------ matching

    /** Match the incoming order against the opposite side, then rest or cancel what is left. */
    private void enter(long seq, Order taker, ExecutionListener out) {
        match(seq, taker, out);
        if (taker.remaining == 0) {
            pool.release(taker);
        } else if (taker.type == OrderType.LIMIT) {
            PriceLevels own = taker.side == Side.BUY ? bids : asks;
            own.getOrCreate(taker.price).append(taker);
            orders.put(taker.orderId, taker);
        } else {
            out.onCanceled(seq, taker.orderId, config.symbolId(), taker.remaining, CancelReason.UNFILLED_REMAINDER);
            pool.release(taker);
        }
    }

    private void match(long seq, Order taker, ExecutionListener out) {
        PriceLevels opposite = taker.side == Side.BUY ? asks : bids;
        boolean anyPrice = taker.type == OrderType.MARKET;
        while (taker.remaining > 0) {
            PriceLevel level = opposite.best();
            if (level == null || !(anyPrice || crosses(taker.side, taker.price, level.price))) {
                return;
            }
            Order maker = level.head;
            while (maker != null && taker.remaining > 0) {
                long qty = Math.min(taker.remaining, maker.remaining);
                taker.remaining -= qty;
                maker.remaining -= qty;
                level.reduce(qty);
                emitTrade(seq, taker, maker, level.price, qty, out);
                Order nextMaker = maker.next;
                if (maker.remaining == 0) {
                    level.remove(maker);
                    orders.remove(maker.orderId);
                    pool.release(maker);
                }
                maker = nextMaker;
            }
            if (level.isEmpty()) {
                opposite.removeEmpty(level);
            }
        }
    }

    private void emitTrade(long seq, Order taker, Order maker, long price, long qty, ExecutionListener out) {
        Order buy = taker.side == Side.BUY ? taker : maker;
        Order sell = taker.side == Side.BUY ? maker : taker;
        out.onTrade(seq, tradeIds.next(), config.symbolId(), price, qty, taker.side,
                buy.orderId, buy.accountId, sell.orderId, sell.accountId, buy.remaining, sell.remaining);
    }

    private static boolean crosses(Side takerSide, long takerPrice, long bookPrice) {
        return takerSide == Side.BUY ? takerPrice >= bookPrice : takerPrice <= bookPrice;
    }

    private boolean canFillCompletely(Side side, long limit, long quantity) {
        PriceLevels opposite = side == Side.BUY ? asks : bids;
        long available = 0;
        for (PriceLevel l = opposite.best(); l != null && crosses(side, limit, l.price); l = opposite.next(l)) {
            available += l.totalQuantity;
            if (available >= quantity) {
                return true;
            }
        }
        return false;
    }

    private RejectReason validatePrice(long price) {
        if (price <= 0) return RejectReason.INVALID_PRICE;
        if (!config.inBand(price)) return RejectReason.PRICE_OUT_OF_BAND;
        return null;
    }

    private void unlink(Order order) {
        PriceLevel level = order.level;
        level.remove(order);
        if (level.isEmpty()) {
            (order.side == Side.BUY ? bids : asks).removeEmpty(level);
        }
        orders.remove(order.orderId);
    }

    // ------------------------------------------------------------------------------------------------ queries

    public Order order(long orderId) {
        return orders.get(orderId);
    }

    public int orderCount() {
        return orders.size();
    }

    public PriceLevel bestBid() {
        return bids.best();
    }

    public PriceLevel bestAsk() {
        return asks.best();
    }

    public int levelCount(Side side) {
        return (side == Side.BUY ? bids : asks).size();
    }

    /** Visit up to {@code maxLevels} levels of one side, best first. */
    public void forEachLevel(Side side, int maxLevels, Consumer<PriceLevel> visitor) {
        PriceLevels levels = side == Side.BUY ? bids : asks;
        int n = 0;
        for (PriceLevel l = levels.best(); l != null && n < maxLevels; l = levels.next(l), n++) {
            visitor.accept(l);
        }
    }

    /** Visit every resting order of one side in priority order (used by snapshots). */
    public void forEachOrder(Side side, Consumer<Order> visitor) {
        PriceLevels levels = side == Side.BUY ? bids : asks;
        for (PriceLevel l = levels.best(); l != null; l = levels.next(l)) {
            for (Order o = l.head; o != null; o = o.next) {
                visitor.accept(o);
            }
        }
    }

    /**
     * Put an order straight into the book at the back of its level, without matching. Only for restoring
     * a snapshot, where orders are replayed in their original priority order.
     */
    public void restore(long orderId, long accountId, Side side, long price, long quantity, long remaining,
                        long priorityTime) {
        Order o = pool.acquire();
        o.orderId = orderId;
        o.accountId = accountId;
        o.symbolId = config.symbolId();
        o.side = side;
        o.type = OrderType.LIMIT;
        o.price = price;
        o.quantity = quantity;
        o.remaining = remaining;
        o.priorityTime = priorityTime;
        (side == Side.BUY ? bids : asks).getOrCreate(price).append(o);
        orders.put(orderId, o);
    }

    /**
     * Canonical text form of the whole book: "B 250: 7x100 9x20 | ..." best levels first. Two books with
     * the same state produce the same string, which the tests rely on.
     */
    public String dump() {
        StringBuilder sb = new StringBuilder();
        for (Side side : Side.values()) {
            sb.append(side == Side.BUY ? "B" : "S");
            PriceLevels levels = side == Side.BUY ? bids : asks;
            for (PriceLevel l = levels.best(); l != null; l = levels.next(l)) {
                sb.append(' ').append(l.price).append(':');
                for (Order o = l.head; o != null; o = o.next) {
                    sb.append(' ').append(o.orderId).append('x').append(o.remaining);
                }
                sb.append(" (").append(l.totalQuantity).append(") |");
            }
            sb.append('\n');
        }
        return sb.toString();
    }
}
