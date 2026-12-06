package com.exchange.core.sim;

import com.exchange.core.domain.Command;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.Side;

import java.util.SplittableRandom;

/**
 * Synthetic but market-like order flow for benchmarks and load tests (no invalid input):
 * <ul>
 *   <li>~55% passive limit orders placed 0-20 ticks away from a drifting mid price</li>
 *   <li>~10% aggressive limit / IOC / market orders that cross the spread and trade</li>
 *   <li>~35% cancels of orders that are probably still live (most real order traffic is cancels)</li>
 * </ul>
 * Uses a fixed seed so every run sends the same stream.
 */
public final class OrderFlowGenerator {
    private final SplittableRandom rnd;
    private final int symbols;
    private final long[] mid;
    private final long midMin;
    private final long midMax;
    private final long[] liveIds;     // ring of recent order ids we may cancel
    private final int[] liveSymbols;
    private int liveCursor;
    private long nextOrderId;
    private final int accounts;

    public OrderFlowGenerator(long seed, int symbols, long startMid, int accounts, long firstOrderId) {
        this.rnd = new SplittableRandom(seed);
        this.symbols = symbols;
        this.mid = new long[symbols];
        java.util.Arrays.fill(mid, startMid);
        this.midMin = startMid - startMid / 10;
        this.midMax = startMid + startMid / 10;
        this.liveIds = new long[4096];
        this.liveSymbols = new int[4096];
        this.accounts = accounts;
        this.nextOrderId = firstOrderId;
    }

    public Command next(Command c) {
        int sym = rnd.nextInt(symbols);
        if (rnd.nextInt(64) == 0) {
            mid[sym] = Math.max(midMin, Math.min(midMax, mid[sym] + rnd.nextInt(-2, 3)));
        }
        int roll = rnd.nextInt(100);
        if (roll < 35 && nextOrderId > 1) {
            int i = rnd.nextInt(liveIds.length);
            if (liveIds[i] != 0) {
                c.cancel(liveIds[i], liveSymbols[i]);
                liveIds[i] = 0;
                return c;
            }
        }
        Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
        long id = nextOrderId++;
        long qty = 1 + rnd.nextInt(10) * 10L;
        long account = 1 + rnd.nextInt(accounts);
        if (roll >= 90) {
            int t = rnd.nextInt(3);
            OrderType type = t == 0 ? OrderType.MARKET : t == 1 ? OrderType.IOC : OrderType.LIMIT;
            long px = side == Side.BUY ? mid[sym] + rnd.nextInt(1, 6) : mid[sym] - rnd.nextInt(1, 6);
            c.newOrder(id, account, sym, side, type, px, qty);
        } else {
            long offset = 1 + Math.min(20, (long) Math.abs(rnd.nextDouble() * rnd.nextDouble() * 25));
            long px = side == Side.BUY ? mid[sym] - offset + 1 : mid[sym] + offset - 1;
            c.newOrder(id, account, sym, side, OrderType.LIMIT, px, qty);
            liveIds[liveCursor] = id;
            liveSymbols[liveCursor] = sym;
            liveCursor = (liveCursor + 1) & (liveIds.length - 1);
        }
        return c;
    }

    public long lastOrderId() {
        return nextOrderId - 1;
    }
}
