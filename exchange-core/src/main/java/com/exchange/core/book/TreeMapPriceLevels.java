package com.exchange.core.book;

import com.exchange.core.domain.Side;

import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.Map;
import java.util.TreeMap;

/** Price levels in a red-black tree ({@link TreeMap}), with bids sorted descending and asks ascending. */
public final class TreeMapPriceLevels implements PriceLevels {
    private final TreeMap<Long, PriceLevel> levels;
    private final ArrayDeque<PriceLevel> spare = new ArrayDeque<>(); // recycled empty levels

    public TreeMapPriceLevels(Side side) {
        Comparator<Long> order = side == Side.BUY ? Comparator.reverseOrder() : Comparator.naturalOrder();
        this.levels = new TreeMap<>(order);
    }

    @Override
    public PriceLevel best() {
        Map.Entry<Long, PriceLevel> e = levels.firstEntry();
        return e == null ? null : e.getValue();
    }

    @Override
    public PriceLevel get(long price) {
        return levels.get(price);
    }

    @Override
    public PriceLevel getOrCreate(long price) {
        PriceLevel level = levels.get(price);
        if (level == null) {
            level = spare.pollFirst();
            if (level == null) {
                level = new PriceLevel(price);
            } else {
                level.reset(price);
            }
            levels.put(price, level);
        }
        return level;
    }

    @Override
    public void removeEmpty(PriceLevel level) {
        levels.remove(level.price);
        level.reset(0);
        spare.addFirst(level);
    }

    @Override
    public PriceLevel next(PriceLevel level) {
        // "higher" in comparator order = worse price on both sides
        Map.Entry<Long, PriceLevel> e = levels.higherEntry(level.price);
        return e == null ? null : e.getValue();
    }

    @Override
    public int size() {
        return levels.size();
    }
}
