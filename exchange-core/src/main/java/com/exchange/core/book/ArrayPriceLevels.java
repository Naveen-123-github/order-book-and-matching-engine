package com.exchange.core.book;

import com.exchange.core.domain.Side;

/**
 * Price levels stored in an array with one slot per tick between {@code minPrice} and {@code maxPrice}.
 * Real exchanges have such a band anyway (daily price limits / circuit filters), which is what makes this
 * possible.
 *
 * <p>Lookup of any price is a single array index, and once a slot's {@link PriceLevel} object exists it is
 * reused forever, so there is no allocation and no tree rebalancing. The cost: when the best level empties
 * we scan towards worse prices for the next active slot. In real markets liquidity sits close to the best
 * price, so that scan is usually short. Memory is O(band width), not O(active levels).
 */
public final class ArrayPriceLevels implements PriceLevels {
    private final boolean bids;
    private final long minPrice;
    private final PriceLevel[] slots;
    private int bestIdx = -1;
    private int activeCount;

    public ArrayPriceLevels(Side side, long minPrice, long maxPrice) {
        long width = maxPrice - minPrice + 1;
        if (width <= 0 || width > 50_000_000) {
            throw new IllegalArgumentException("price band too wide for an array book: " + width + " ticks");
        }
        this.bids = side == Side.BUY;
        this.minPrice = minPrice;
        this.slots = new PriceLevel[(int) width];
    }

    private int index(long price) {
        return (int) (price - minPrice);
    }

    /** true if {@code a} is a better price index than {@code b} for this side. */
    private boolean better(int a, int b) {
        return bids ? a > b : a < b;
    }

    @Override
    public PriceLevel best() {
        return activeCount == 0 ? null : slots[bestIdx];
    }

    @Override
    public PriceLevel get(long price) {
        PriceLevel level = slots[index(price)];
        return level != null && level.active ? level : null;
    }

    @Override
    public PriceLevel getOrCreate(long price) {
        int idx = index(price);
        PriceLevel level = slots[idx];
        if (level == null) {
            level = new PriceLevel(price);
            slots[idx] = level;
        }
        if (!level.active) {
            level.active = true;
            if (activeCount == 0 || better(idx, bestIdx)) {
                bestIdx = idx;
            }
            activeCount++;
        }
        return level;
    }

    @Override
    public void removeEmpty(PriceLevel level) {
        level.active = false;
        level.head = null;
        level.tail = null;
        level.totalQuantity = 0;
        level.orderCount = 0;
        activeCount--;
        int idx = index(level.price);
        if (idx == bestIdx) {
            bestIdx = activeCount == 0 ? -1 : scanWorse(idx);
        }
    }

    private int scanWorse(int fromExclusive) {
        int step = bids ? -1 : 1;
        for (int i = fromExclusive + step; i >= 0 && i < slots.length; i += step) {
            PriceLevel l = slots[i];
            if (l != null && l.active) {
                return i;
            }
        }
        return -1;
    }

    @Override
    public PriceLevel next(PriceLevel level) {
        int i = scanWorse(index(level.price));
        return i < 0 ? null : slots[i];
    }

    @Override
    public int size() {
        return activeCount;
    }
}
