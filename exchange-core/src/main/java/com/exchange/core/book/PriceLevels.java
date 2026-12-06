package com.exchange.core.book;

/**
 * One side of a book: the set of non-empty price levels, ordered best first
 * (highest price for bids, lowest for asks).
 *
 * <p>Two implementations, chosen per symbol, so the choice can be benchmarked on the same matching code:
 * <ul>
 *   <li>{@link TreeMapPriceLevels}: red-black tree. O(log L) best/insert/remove for L levels, any price allowed.</li>
 *   <li>{@link ArrayPriceLevels}: one slot per tick inside a fixed price band. O(1) lookup, contiguous memory,
 *       but needs a bounded price range and may scan to find the next best level.</li>
 * </ul>
 * Why not a heap (PriorityQueue)? A heap gives O(1) peek at the best price but cancelling an order deep in the
 * book needs O(n) search, and walking levels in price order (for depth or FOK checks) needs repeated pops.
 */
public interface PriceLevels {

    /** Best level, or null if this side is empty. */
    PriceLevel best();

    /** The level at exactly this price, or null if there are no orders at it. */
    PriceLevel get(long price);

    /** The level at this price, creating an empty one and linking it in if needed. */
    PriceLevel getOrCreate(long price);

    /** Unlink a level that has just become empty. */
    void removeEmpty(PriceLevel level);

    /** The next worse level after {@code level}, or null. */
    PriceLevel next(PriceLevel level);

    /** Number of non-empty levels. */
    int size();
}
