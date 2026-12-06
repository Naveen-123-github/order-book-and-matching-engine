package com.exchange.core.book;

/**
 * Static data for one instrument.
 *
 * @param minPrice lowest accepted limit price in ticks (price band / circuit limit)
 * @param maxPrice highest accepted limit price in ticks
 */
public record SymbolConfig(int symbolId, String symbol, long minPrice, long maxPrice, BookType bookType) {
    public SymbolConfig {
        if (symbolId < 0) throw new IllegalArgumentException("symbolId must be >= 0");
        if (minPrice <= 0 || maxPrice < minPrice) throw new IllegalArgumentException("bad price band");
    }

    public boolean inBand(long price) {
        return price >= minPrice && price <= maxPrice;
    }
}
