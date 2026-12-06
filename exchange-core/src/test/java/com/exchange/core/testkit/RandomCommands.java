package com.exchange.core.testkit;

import com.exchange.core.domain.Command;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.Side;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;

/**
 * Random but realistic command stream: prices cluster around a drifting mid price so books cross often,
 * with a sprinkling of invalid input (zero quantity, out-of-band prices, unknown ids, duplicates) so the
 * reject paths get exercised too. Seeded, so every failure can be reproduced exactly.
 */
public final class RandomCommands {
    private final SplittableRandom rnd;
    private final int symbols;
    private final long[] mid;
    private final long startMid;
    private final List<long[]> issued = new ArrayList<>(); // {orderId, symbolId}
    private long nextOrderId = 1;
    private long sequence;

    public RandomCommands(long seed, int symbols, long startMid) {
        this.rnd = new SplittableRandom(seed);
        this.symbols = symbols;
        this.mid = new long[symbols];
        this.startMid = startMid;
        java.util.Arrays.fill(mid, startMid);
    }

    public Command next(Command c) {
        int sym = rnd.nextInt(symbols);
        if (rnd.nextInt(50) == 0) {
            mid[sym] = Math.max(startMid - 50, Math.min(startMid + 50, mid[sym] + rnd.nextInt(-3, 4))); // bounded random walk
        }
        int roll = rnd.nextInt(100);
        if (roll < 14 && !issued.isEmpty()) {
            long[] target = pickIssued();
            c.cancel(rnd.nextInt(20) == 0 ? -5 : target[0], (int) target[1]);
        } else if (roll < 20 && !issued.isEmpty()) {
            long[] target = pickIssued();
            long qty = rnd.nextInt(30) == 0 ? 0 : rnd.nextLong(1, 120);
            c.modify(target[0], (int) target[1], price(target[1] < symbols ? (int) target[1] : 0), qty);
        } else {
            long id = rnd.nextInt(200) == 0 && !issued.isEmpty() ? pickIssued()[0] : nextOrderId++;
            Side side = rnd.nextBoolean() ? Side.BUY : Side.SELL;
            int t = rnd.nextInt(100);
            OrderType type = t < 76 ? OrderType.LIMIT : t < 84 ? OrderType.MARKET : t < 93 ? OrderType.IOC : OrderType.FOK;
            long qty = rnd.nextInt(100) == 0 ? 0 : rnd.nextLong(1, 100);
            int s = rnd.nextInt(400) == 0 ? symbols + 3 : sym; // occasionally unknown symbol
            c.newOrder(id, rnd.nextLong(1, 50), s, side, type, price(sym), qty);
            issued.add(new long[]{id, s});
        }
        c.sequence = ++sequence;
        return c;
    }

    private long[] pickIssued() {
        // bias towards recent orders, which are more likely to still be live
        int n = issued.size();
        int idx = rnd.nextInt(4) == 0 ? rnd.nextInt(n) : Math.max(0, n - 1 - rnd.nextInt(Math.min(n, 300)));
        return issued.get(idx);
    }

    private long price(int sym) {
        int r = rnd.nextInt(300);
        if (r == 0) return 0;              // invalid
        if (r == 1) return 5;              // below band
        if (r == 2) return 1_000_000;      // above band
        return mid[sym] + rnd.nextInt(-15, 16);
    }
}
