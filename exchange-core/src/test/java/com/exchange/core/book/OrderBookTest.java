package com.exchange.core.book;

import com.exchange.core.domain.Command;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.testkit.RecordingListener;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Hand-written scenarios. Every test runs against both the tree and the array book. */
class OrderBookTest {
    private static final int SYM = 0;
    private RecordingListener out;
    private MatchingEngine engine;
    private long seq;

    private void setUp(BookType type) {
        out = new RecordingListener();
        engine = new MatchingEngine(List.of(new SymbolConfig(SYM, "ABC", 100, 1_000, type)), 1024, out);
        seq = 0;
    }

    private void limit(long id, long acct, Side side, long price, long qty) {
        engine.onCommand(new Command().newOrder(id, acct, SYM, side, OrderType.LIMIT, price, qty).withSeq(++seq));
    }

    private void order(long id, Side side, OrderType type, long price, long qty) {
        engine.onCommand(new Command().newOrder(id, 9, SYM, side, type, price, qty).withSeq(++seq));
    }

    private OrderBook book() {
        return engine.book(SYM);
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void partialFillLeavesRemainderResting(BookType type) {
        setUp(type);
        limit(1, 1, Side.BUY, 250, 100);   // Asha
        limit(2, 2, Side.BUY, 249, 50);    // Ravi
        out.clear();
        limit(3, 3, Side.SELL, 248, 60);   // Meera crosses
        assertEquals(List.of("TRD seq=3 trade=1 sym=0 60@250 aggr=SELL buy=1/1 left 40 sell=3/3 left 0"), out.trades());
        assertEquals(250, book().bestBid().price());
        assertEquals(40, book().bestBid().totalQuantity());
        assertNull(book().bestAsk());
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void timePriorityWithinALevel(BookType type) {
        setUp(type);
        limit(1, 1, Side.SELL, 300, 10);
        limit(2, 2, Side.SELL, 300, 10);
        limit(3, 3, Side.SELL, 300, 10);
        out.clear();
        limit(4, 4, Side.BUY, 300, 15);
        List<String> trades = out.trades();
        assertEquals(2, trades.size());
        assertTrue(trades.get(0).contains("sell=1/1 left 0"), trades.get(0));
        assertTrue(trades.get(1).contains("10@300") || trades.get(1).contains("5@300"));
        assertTrue(trades.get(1).contains("sell=2/2 left 5"), trades.get(1));
        assertEquals("B\nS 300: 2x5 3x10 (15) |\n", book().dump());
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void pricePriorityAndTradeAtMakerPrice(BookType type) {
        setUp(type);
        limit(1, 1, Side.SELL, 305, 10);
        limit(2, 2, Side.SELL, 301, 10);
        limit(3, 3, Side.SELL, 303, 10);
        out.clear();
        limit(4, 4, Side.BUY, 310, 25); // sweeps 301, 303, then half of 305
        assertEquals(List.of(
                "TRD seq=4 trade=1 sym=0 10@301 aggr=BUY buy=4/4 left 15 sell=2/2 left 0",
                "TRD seq=4 trade=2 sym=0 10@303 aggr=BUY buy=4/4 left 5 sell=3/3 left 0",
                "TRD seq=4 trade=3 sym=0 5@305 aggr=BUY buy=4/4 left 0 sell=1/1 left 5"), out.trades());
        assertEquals("B\nS 305: 1x5 (5) |\n", book().dump());
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void marketOrderCancelsUnfilledRemainder(BookType type) {
        setUp(type);
        limit(1, 1, Side.BUY, 200, 10);
        out.clear();
        order(2, Side.SELL, OrderType.MARKET, 0, 25);
        assertEquals(1, out.trades().size());
        assertEquals("CXL seq=2 id=2 sym=0 qty=15 UNFILLED_REMAINDER", out.events.get(out.events.size() - 1));
        assertNull(book().bestBid());
        assertNull(book().bestAsk());
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void iocNeverRests(BookType type) {
        setUp(type);
        limit(1, 1, Side.SELL, 500, 5);
        out.clear();
        order(2, Side.BUY, OrderType.IOC, 499, 5);
        assertEquals(0, out.trades().size());
        assertEquals("CXL seq=2 id=2 sym=0 qty=5 UNFILLED_REMAINDER", out.events.get(1));
        assertNull(book().bestBid());
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void fokIsAllOrNothing(BookType type) {
        setUp(type);
        limit(1, 1, Side.SELL, 500, 5);
        limit(2, 1, Side.SELL, 501, 5);
        out.clear();
        order(3, Side.BUY, OrderType.FOK, 501, 11);
        assertEquals(0, out.trades().size());
        assertTrue(out.events.get(1).endsWith("FOK_NOT_FILLABLE"));
        order(4, Side.BUY, OrderType.FOK, 501, 10);
        assertEquals(2, out.trades().size());
        assertNull(book().bestAsk());
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void cancelRemovesOrderAndEmptyLevel(BookType type) {
        setUp(type);
        limit(1, 1, Side.BUY, 200, 10);
        limit(2, 1, Side.BUY, 210, 10);
        engine.onCommand(new Command().cancel(2, SYM).withSeq(++seq));
        assertEquals(200, book().bestBid().price());
        assertEquals(1, book().levelCount(Side.BUY));
        engine.onCommand(new Command().cancel(2, SYM).withSeq(++seq));
        assertEquals("REJ seq=4 id=2 sym=0 UNKNOWN_ORDER", out.events.get(out.events.size() - 1));
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void reducingQuantityKeepsPriorityButRepricingLosesIt(BookType type) {
        setUp(type);
        limit(1, 1, Side.BUY, 200, 10);
        limit(2, 2, Side.BUY, 200, 10);
        engine.onCommand(new Command().modify(1, SYM, 200, 4).withSeq(++seq));
        assertEquals("B 200: 1x4 2x10 (14) |\nS\n", book().dump());
        engine.onCommand(new Command().modify(1, SYM, 200, 8).withSeq(++seq)); // increase -> back of queue
        assertEquals("B 200: 2x10 1x8 (18) |\nS\n", book().dump());
        engine.onCommand(new Command().modify(2, SYM, 205, 10).withSeq(++seq)); // reprice
        assertEquals("B 205: 2x10 (10) | 200: 1x8 (8) |\nS\n", book().dump());
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void rejectsBadInput(BookType type) {
        setUp(type);
        order(0, Side.BUY, OrderType.LIMIT, 200, 1);
        order(1, Side.BUY, OrderType.LIMIT, 200, 0);
        order(2, Side.BUY, OrderType.LIMIT, 0, 1);
        order(3, Side.BUY, OrderType.LIMIT, 5_000, 1);
        order(4, Side.BUY, OrderType.LIMIT, 200, 1);
        order(4, Side.BUY, OrderType.LIMIT, 200, 1);
        engine.onCommand(new Command().newOrder(5, 1, 77, Side.BUY, OrderType.LIMIT, 200, 1).withSeq(++seq));
        assertEquals(List.of(
                "REJ seq=1 id=0 sym=0 INVALID_ORDER_ID",
                "REJ seq=2 id=1 sym=0 INVALID_QUANTITY",
                "REJ seq=3 id=2 sym=0 INVALID_PRICE",
                "REJ seq=4 id=3 sym=0 PRICE_OUT_OF_BAND",
                "ACK seq=5 id=4 acct=9 sym=0 BUY 1@200",
                "REJ seq=6 id=4 sym=0 DUPLICATE_ORDER_ID",
                "REJ seq=7 id=5 sym=77 UNKNOWN_SYMBOL"), out.events);
    }

    @ParameterizedTest
    @EnumSource(BookType.class)
    void poolIsReusedInSteadyState(BookType type) {
        setUp(type);
        for (int i = 1; i <= 10_000; i++) {
            limit(2L * i, 1, Side.BUY, 200, 1);
            limit(2L * i + 1, 2, Side.SELL, 200, 1);
        }
        assertEquals(0, book().orderCount());
        assertEquals(0, engine.pool().allocationsOnEmpty());
    }
}
