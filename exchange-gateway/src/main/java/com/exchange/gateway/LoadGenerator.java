package com.exchange.gateway;

import com.exchange.core.domain.Command;
import com.exchange.core.domain.CommandType;
import com.exchange.core.sim.OrderFlowGenerator;
import org.HdrHistogram.Histogram;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

/**
 * Drives a running gateway over real TCP and measures order round-trip time: from the moment an order was
 * <i>scheduled</i> to be sent until its ACCEPTED/REJECTED arrives (so stalls are not hidden; see coordinated
 * omission in docs/phase-2). Each connection has a sender thread (paced) and a receiver thread.
 *
 * <pre>
 * java -cp ... com.exchange.gateway.LoadGenerator --host=localhost --port=9001 --connections=4 --rate=50000 --seconds=10 [--mid=10000]
 * </pre>
 */
public final class LoadGenerator {
    private static final int MASK = (1 << 20) - 1;

    public static void main(String[] args) throws Exception {
        String host = GatewayMain.arg(args, "host", "localhost");
        int port = Integer.parseInt(GatewayMain.arg(args, "port", "9001"));
        int connections = Integer.parseInt(GatewayMain.arg(args, "connections", "4"));
        int rate = Integer.parseInt(GatewayMain.arg(args, "rate", "20000"));
        int seconds = Integer.parseInt(GatewayMain.arg(args, "seconds", "10"));
        int warmup = Integer.parseInt(GatewayMain.arg(args, "warmup", "3"));
        long firstAccount = Long.parseLong(GatewayMain.arg(args, "first-account", "1"));
        long mid = Long.parseLong(GatewayMain.arg(args, "mid", "10000"));
        Result r = run(host, port, connections, rate, seconds, warmup, firstAccount, mid);
        System.out.println(r);
    }

    public record Result(int connections, int targetRate, double achievedRate, long acks, long fills, long rejects,
                         Histogram latencyNanos) {
        @Override
        public String toString() {
            Histogram h = latencyNanos;
            return String.format("loadgen connections=%d target=%,d msgs/s sent=%,.0f msgs/s (orders+cancels) acks=%,d fills=%,d rejects=%,d%n"
                            + "  order round trip: p50=%.1fus p90=%.1fus p99=%.1fus p99.9=%.1fus max=%.1fus",
                    connections, targetRate, achievedRate, acks, fills, rejects,
                    h.getValueAtPercentile(50) / 1e3, h.getValueAtPercentile(90) / 1e3, h.getValueAtPercentile(99) / 1e3,
                    h.getValueAtPercentile(99.9) / 1e3, h.getMaxValue() / 1e3);
        }
    }

    public static Result run(String host, int port, int connections, int rate, int seconds, int warmupSeconds,
                             long firstAccount) throws Exception {
        return run(host, port, connections, rate, seconds, warmupSeconds, firstAccount, 10_000);
    }

    /** @param mid starting mid price in ticks; prices wander around it (keep it inside the symbols' price band) */
    public static Result run(String host, int port, int connections, int rate, int seconds, int warmupSeconds,
                             long firstAccount, long mid) throws Exception {
        List<Conn> conns = new ArrayList<>();
        for (int i = 0; i < connections; i++) {
            conns.add(new Conn(host, port, firstAccount + i, i, (long) connections * 1_000_000_000L / rate, mid));
        }
        CountDownLatch done = new CountDownLatch(connections);
        long start = System.nanoTime() + 50_000_000L;
        long measureFrom = start + warmupSeconds * 1_000_000_000L;
        long end = measureFrom + seconds * 1_000_000_000L;
        for (Conn c : conns) c.start(start, measureFrom, end, done);
        done.await();
        Thread.sleep(500); // let the last responses arrive
        Histogram total = new Histogram(3);
        total.setAutoResize(true);
        long acks = 0, fills = 0, rejects = 0, sent = 0;
        for (Conn c : conns) {
            c.close();
            total.add(c.histogram);
            acks += c.acks.get();
            fills += c.fills.get();
            rejects += c.rejects.get();
            sent += c.sentMeasured;
        }
        return new Result(connections, rate, sent / (double) seconds, acks, fills, rejects, total);
    }

    static final class Conn {
        final GatewayClient client;
        final long interval;
        final int index;
        final AtomicLongArray sendTimes = new AtomicLongArray(MASK + 1);
        final AtomicLongArray liveOrders = new AtomicLongArray(4096);
        final AtomicLong liveCursor = new AtomicLong();
        final Histogram histogram = new Histogram(3);
        final AtomicLong acks = new AtomicLong(), fills = new AtomicLong(), rejects = new AtomicLong();
        volatile long measureFrom;
        long sentMeasured;
        volatile boolean closing;
        final long mid;

        Conn(String host, int port, long account, int index, long interval, long mid) throws Exception {
            this.client = new GatewayClient(host, port);
            if (!client.login(account)) throw new IllegalStateException("login refused for account " + account);
            this.interval = interval;
            this.index = index;
            this.mid = mid;
            histogram.setAutoResize(true);
        }

        void start(long start, long measureFrom, long end, CountDownLatch done) {
            this.measureFrom = measureFrom;
            Thread receiver = new Thread(this::receive, "loadgen-rx-" + index);
            receiver.setDaemon(true);
            receiver.start();
            Thread sender = new Thread(() -> {
                try {
                    send(start, measureFrom, end);
                } catch (Exception e) {
                    if (!closing) e.printStackTrace();
                } finally {
                    done.countDown();
                }
            }, "loadgen-tx-" + index);
            sender.setDaemon(true);
            sender.start();
        }

        private void send(long start, long measureFrom, long end) throws Exception {
            OrderFlowGenerator gen = new OrderFlowGenerator(100 + index, 4, mid, 1, 1);
            Command c = new Command();
            long next = start;
            long clientOrderId = 0;
            while (next < end) {
                long now;
                while ((now = System.nanoTime()) < next) {
                    if (next - now > 100_000) LockSupport.parkNanos(next - now - 50_000); else Thread.onSpinWait();
                }
                gen.next(c);
                if (c.type == CommandType.CANCEL_ORDER) {
                    long id = liveOrders.get((int) (Math.abs(c.orderId * 31) % liveOrders.length()));
                    if (id != 0) {
                        client.cancel(id, c.symbolId);
                        if (next >= measureFrom) sentMeasured++;
                    } else {
                        next += interval;
                        continue;
                    }
                } else {
                    clientOrderId++;
                    sendTimes.lazySet((int) (clientOrderId & MASK), next); // intended time, not actual
                    client.newOrder(clientOrderId, c.symbolId, c.side.ordinal(), c.orderType.ordinal(), c.price, c.quantity);
                    if (next >= measureFrom) sentMeasured++;
                }
                client.flush();
                next += interval;
            }
        }

        private void receive() {
            try {
                while (!closing) {
                    GatewayClient.Message m = client.read();
                    long now = System.nanoTime();
                    switch (m.type()) {
                        case Protocol.ACCEPTED -> {
                            acks.incrementAndGet();
                            record(m.clientOrderId(), now);
                            int slot = (int) (liveCursor.getAndIncrement() & (liveOrders.length() - 1));
                            liveOrders.lazySet(slot, m.orderId());
                        }
                        case Protocol.REJECTED -> {
                            rejects.incrementAndGet();
                            if (m.clientOrderId() != 0) record(m.clientOrderId(), now);
                        }
                        case Protocol.FILL -> fills.incrementAndGet();
                        default -> { }
                    }
                }
            } catch (Exception e) {
                if (!closing) e.printStackTrace();
            }
        }

        private void record(long clientOrderId, long now) {
            long sentAt = sendTimes.get((int) (clientOrderId & MASK));
            if (sentAt >= measureFrom && sentAt > 0) histogram.recordValue(Math.max(0, now - sentAt));
        }

        void close() throws Exception {
            closing = true;
            client.close();
        }
    }
}
