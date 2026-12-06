package com.exchange.gateway;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.Journal;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class GatewayTest {
    static final int SYM = 0;
    static final int BUY = 0, SELL = 1;
    ExchangeCore core;
    MatchingEngine engine;
    GatewayServer gateway;

    @BeforeEach
    void start() throws Exception {
        engine = new MatchingEngine(List.of(new SymbolConfig(SYM, "ABC", 100, 100_000, BookType.TREE)), 1 << 16,
                ExecutionListener.NO_OP);
        core = new ExchangeCore(engine, Journal.NONE, 0,
                new ExchangeCore.Config(1 << 12, 1 << 14, 256, WaitStrategy.YIELDING, WaitStrategy.YIELDING));
        gateway = new GatewayServer(core, new AtomicLong(), a -> a >= 1 && a <= 10, 0, true);
        core.subscribe(gateway).start();
        gateway.start();
    }

    @AfterEach
    void stop() throws Exception {
        gateway.close();
        core.close();
    }

    GatewayClient client(long account) throws Exception {
        GatewayClient c = new GatewayClient("localhost", gateway.port());
        assertTrue(c.login(account));
        return c;
    }

    @Test
    void loginIsRequiredAndChecked() throws Exception {
        try (GatewayClient c = new GatewayClient("localhost", gateway.port())) {
            c.newOrder(1, SYM, BUY, OrderType.LIMIT.ordinal(), 500, 10).flush();
            GatewayClient.Message m = c.read();
            assertEquals(Protocol.REJECTED, m.type());
            assertEquals(GatewayServer.REJECT_NOT_LOGGED_IN, m.reason());
            assertFalse(c.login(999), "unknown account");
            assertTrue(c.login(3));
        }
    }

    @Test
    void crossingOrdersAreAcknowledgedAndFilledOnBothSessions() throws Exception {
        try (GatewayClient asha = client(1); GatewayClient meera = client(2)) {
            asha.newOrder(11, SYM, BUY, OrderType.LIMIT.ordinal(), 250, 100).flush();
            GatewayClient.Message ack = asha.read();
            assertEquals(Protocol.ACCEPTED, ack.type());
            assertEquals(11, ack.clientOrderId());
            long ashaOrder = ack.orderId();

            meera.newOrder(77, SYM, SELL, OrderType.LIMIT.ordinal(), 248, 60).flush();
            assertEquals(Protocol.ACCEPTED, meera.read().type());
            GatewayClient.Message meeraFill = meera.read();
            assertEquals(Protocol.FILL, meeraFill.type());
            assertEquals(250, meeraFill.price(), "trades at the resting order's price");
            assertEquals(60, meeraFill.quantity());
            assertEquals(0, meeraFill.remaining());

            GatewayClient.Message ashaFill = asha.read();
            assertEquals(ashaOrder, ashaFill.orderId());
            assertEquals(40, ashaFill.remaining());

            // Meera cannot cancel Asha's order
            meera.cancel(ashaOrder, SYM).flush();
            assertEquals(GatewayServer.REJECT_NOT_YOUR_ORDER, meera.read().reason());
            // Asha can
            asha.cancel(ashaOrder, SYM).flush();
            GatewayClient.Message cxl = asha.read();
            assertEquals(Protocol.CANCELED, cxl.type());
            assertEquals(40, cxl.quantity());
            assertEquals(CancelReason.USER.ordinal(), cxl.reason());
        }
    }

    @Test
    void engineRejectsAreRoutedBackWithTheClientsId() throws Exception {
        try (GatewayClient c = client(1)) {
            c.newOrder(5, SYM, BUY, OrderType.LIMIT.ordinal(), 50, 10).flush(); // below the price band
            GatewayClient.Message m = c.read();
            assertEquals(Protocol.REJECTED, m.type());
            assertEquals(5, m.clientOrderId());
            assertEquals(RejectReason.PRICE_OUT_OF_BAND.ordinal(), m.reason());
        }
    }

    @Test
    void framesSplitAcrossManyTcpSegmentsAreReassembled() throws Exception {
        try (GatewayClient c = client(1)) {
            java.nio.ByteBuffer b = java.nio.ByteBuffer.allocate(64);
            Protocol.newOrder(b, 9, SYM, BUY, OrderType.LIMIT.ordinal(), 300, 1);
            byte[] frame = java.util.Arrays.copyOf(b.array(), b.position());
            for (byte x : frame) {
                c.writeRaw(new byte[]{x}); // one byte per write
                Thread.sleep(2);
            }
            GatewayClient.Message m = c.read();
            assertEquals(Protocol.ACCEPTED, m.type());
            assertEquals(9, m.clientOrderId());
        }
    }

    @Test
    void disconnectCancelsRestingOrders() throws Exception {
        GatewayClient c = client(1);
        c.newOrder(1, SYM, BUY, OrderType.LIMIT.ordinal(), 400, 10).flush();
        assertEquals(Protocol.ACCEPTED, c.read().type());
        assertEquals(1, engine.book(SYM).orderCount());
        c.close();
        long deadline = System.currentTimeMillis() + 5_000;
        while (engine.book(SYM).bestBid() != null && System.currentTimeMillis() < deadline) Thread.sleep(10);
        assertNull(engine.book(SYM).bestBid(), "the order should be cancelled when its session drops");
    }

    @Test
    void aClientThatNeverReadsIsThrottledWithoutHurtingOthers() throws Exception {
        GatewayClient slow = client(1);
        AtomicLong sent = new AtomicLong();
        Thread flooder = new Thread(() -> {
            try {
                for (int i = 1; i <= 3_000_000; i++) {
                    // IOC that never trades: 2 responses each (ACCEPTED, CANCELED), nothing rests
                    slow.newOrder(i, SYM, BUY, OrderType.IOC.ordinal(), 100, 1);
                    if (i % 100 == 0) slow.flush();
                    sent.set(i);
                }
                slow.flush();
            } catch (Exception expected) {
                // the socket is closed at the end of the test
            }
        });
        flooder.setDaemon(true);
        flooder.start();
        Thread.sleep(3_000);
        long stalledAt = sent.get();
        Thread.sleep(1_000);
        assertTrue(sent.get() < 3_000_000, "the flooder must be blocked by TCP flow control");
        assertEquals(stalledAt, sent.get(), "...and stay blocked while it does not read");

        try (GatewayClient fast = client(2)) {
            long t0 = System.nanoTime();
            fast.newOrder(1, SYM, SELL, OrderType.LIMIT.ordinal(), 90_000, 1).flush();
            assertEquals(Protocol.ACCEPTED, fast.read().type());
            long ms = (System.nanoTime() - t0) / 1_000_000;
            assertTrue(ms < 1_000, "other sessions stay responsive, took " + ms + " ms");
        }
        System.out.printf("slow client stalled after sending %,d orders; gateway read %,d frames%n", stalledAt,
                gateway.framesIn());
        slow.close();
    }
}
