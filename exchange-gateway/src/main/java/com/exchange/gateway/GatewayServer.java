package com.exchange.gateway;

import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.concurrent.SpscRingBuffer;
import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.EngineEvent;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.util.LongObjectHashMap;

import java.io.IOException;
import java.lang.invoke.VarHandle;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;

/**
 * TCP order gateway: one thread, one {@link Selector}, any number of client connections.
 *
 * <p>I/O multiplexing: instead of a thread per connection blocked in read(), all sockets are non-blocking and
 * registered with a Selector (epoll on Linux). {@code select()} sleeps in the kernel until at least one socket
 * is readable or writable, then we service exactly those. One thread can handle thousands of connections and
 * there is nothing to lock because no other thread touches the sessions.
 *
 * <pre>
 *  sockets --read--> frames --tryClaim--> engine input ring (MPSC)
 *  dispatcher thread --onEvent--> outbound ring (SPSC) --wakeup--> this thread --route by orderId--> socket
 * </pre>
 *
 * Backpressure, in both directions:
 * <ul>
 *   <li>Engine input ring full: we stop consuming that connection's bytes. They stay in the kernel's socket
 *       receive buffer; when that fills, TCP flow control (the advertised window shrinks to zero) makes the
 *       client's send() block. The engine's slowness propagates to the sender without dropping anything.</li>
 *   <li>A client that does not read its responses: its outbound buffer grows. Above a high-water mark we stop
 *       reading its new orders; if the buffer overflows we disconnect it ("slow consumer"), so one bad client
 *       cannot make the gateway run out of memory.</li>
 * </ul>
 * Cancel-on-disconnect: when a session drops, its resting orders are cancelled, as most exchanges offer.
 */
public final class GatewayServer implements EventHandler<EngineEvent>, AutoCloseable {
    public static final byte REJECT_NOT_LOGGED_IN = 120;
    public static final byte REJECT_BAD_FIELD = 121;
    public static final byte REJECT_NOT_YOUR_ORDER = 122;

    private static final int IN_BUFFER = 64 * 1024;
    private static final int OUT_BUFFER = 512 * 1024;
    private static final int OUT_HIGH_WATER = OUT_BUFFER / 2;

    private final ExchangeCore core;
    private final AtomicLong orderIds;
    private final LongPredicate accountExists;
    private final boolean cancelOnDisconnect;
    private final Selector selector;
    private final ServerSocketChannel server;
    private final SpscRingBuffer<EngineEvent> outbound = new SpscRingBuffer<>(1 << 16, EngineEvent::new);
    private final AtomicBoolean sleeping = new AtomicBoolean();
    private final LongObjectHashMap<Route> routes = new LongObjectHashMap<>(1 << 16);
    private final List<Session> sessions = new ArrayList<>();
    private final List<Session> dirty = new ArrayList<>();
    private final Thread ioThread;
    private volatile boolean running = true;

    // metrics (written by the I/O thread, read by anyone)
    private final AtomicLong framesIn = new AtomicLong();
    private final AtomicLong framesOut = new AtomicLong();
    private final AtomicLong slowConsumerDisconnects = new AtomicLong();
    private final AtomicLong backpressurePauses = new AtomicLong();
    private volatile int connectionCount;

    static final class Session {
        final SocketChannel channel;
        final SelectionKey key;
        final ByteBuffer in = ByteBuffer.allocateDirect(IN_BUFFER);
        final ByteBuffer out = ByteBuffer.allocateDirect(OUT_BUFFER);
        long accountId;
        boolean engineFull;  // stopped reading because the engine input ring was full
        boolean readPaused;  // stopped reading because our outbound buffer is too full
        boolean closed;
        boolean dirty;

        Session(SocketChannel channel, SelectionKey key) {
            this.channel = channel;
            this.key = key;
        }
    }

    /** Which session owns an order, and the client's own id for it. */
    static final class Route {
        final Session session;
        final long clientOrderId;
        final int symbolId;
        boolean accepted;

        Route(Session session, long clientOrderId, int symbolId) {
            this.session = session;
            this.clientOrderId = clientOrderId;
            this.symbolId = symbolId;
        }
    }

    public GatewayServer(ExchangeCore core, AtomicLong orderIds, LongPredicate accountExists, int port,
                         boolean cancelOnDisconnect) throws IOException {
        this.core = core;
        this.orderIds = orderIds;
        this.accountExists = accountExists;
        this.cancelOnDisconnect = cancelOnDisconnect;
        this.selector = Selector.open();
        this.server = ServerSocketChannel.open();
        server.bind(new InetSocketAddress(port), 1024); // backlog: queue of completed handshakes not yet accepted
        server.configureBlocking(false);
        server.register(selector, SelectionKey.OP_ACCEPT);
        this.ioThread = new Thread(this::run, "gateway-io");
        this.ioThread.setDaemon(true);
    }

    public GatewayServer start() {
        ioThread.start();
        return this;
    }

    public int port() {
        return server.socket().getLocalPort();
    }

    // ------------------------------------------------------------------------------- dispatcher thread side

    @Override
    public void onEvent(EngineEvent event, long sequence, boolean endOfBatch) {
        long seq;
        while ((seq = outbound.tryClaim()) < 0) {
            if (!running) return;
            Thread.onSpinWait(); // gateway is behind: slow the dispatcher down rather than drop responses
        }
        outbound.get(seq).copyFrom(event);
        outbound.publish(seq);
        if (endOfBatch) {
            // Dekker-style handshake with the I/O thread: we wrote the ring then read 'sleeping'; it wrote
            // 'sleeping' then reads the ring. getAndSet is a full fence, so at least one of us sees the other's
            // write and no wake-up is lost. (A plain read here could be reordered before the ring write.)
            if (sleeping.getAndSet(false)) {
                selector.wakeup();
            }
        }
    }

    // ------------------------------------------------------------------------------- I/O thread

    private void run() {
        try {
            while (running) {
                boolean anyEngineFull = sessions.stream().anyMatch(s -> s.engineFull);
                if (outbound.size() == 0 && !anyEngineFull) {
                    sleeping.set(true);
                    VarHandle.fullFence(); // StoreLoad: publish 'sleeping' before re-checking the ring
                    if (outbound.size() == 0) {
                        selector.select(100);
                    }
                    sleeping.set(false);
                } else if (anyEngineFull) {
                    selector.select(1); // engine is full: poll gently until it drains
                } else {
                    selector.selectNow();
                }
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    if (!key.isValid()) continue;
                    if (key.isAcceptable()) accept();
                    Session s = (Session) key.attachment();
                    if (s == null) continue;
                    if (key.isValid() && key.isReadable()) read(s);
                    if (key.isValid() && key.isWritable()) flush(s);
                }
                drainOutbound();
                for (Session s : sessions) {
                    if (s.engineFull && !s.closed) {
                        s.engineFull = false;
                        processFrames(s);
                    }
                }
                flushDirty();
            }
        } catch (IOException e) {
            if (running) System.err.println("gateway I/O loop failed: " + e);
        } finally {
            for (Session s : new ArrayList<>(sessions)) close(s, false);
        }
    }

    private void accept() throws IOException {
        SocketChannel ch;
        while ((ch = server.accept()) != null) {
            ch.configureBlocking(false);
            // Nagle's algorithm holds small writes back for up to ~40 ms to coalesce them (and interacts badly
            // with delayed ACKs). For small latency-sensitive messages we always disable it.
            ch.setOption(StandardSocketOptions.TCP_NODELAY, true);
            SelectionKey key = ch.register(selector, SelectionKey.OP_READ);
            Session s = new Session(ch, key);
            key.attach(s);
            sessions.add(s);
            connectionCount = sessions.size();
        }
    }

    private void read(Session s) {
        try {
            int n = s.channel.read(s.in);
            if (n < 0) {
                close(s, true);
                return;
            }
            processFrames(s);
        } catch (IOException e) {
            close(s, true);
        }
    }

    /** Parse every complete frame in the input buffer. A partial frame stays for the next read. */
    private void processFrames(Session s) {
        ByteBuffer in = s.in;
        in.flip();
        try {
            while (in.remaining() >= 2) {
                int start = in.position();
                int length = in.getShort(start) & 0xFFFF;
                if (in.remaining() < 2 + length) break; // partial frame: wait for more bytes
                byte type = in.get(start + 2);
                if (length < 1 || Protocol.bodyLength(type) != length - 1) {
                    in.clear();
                    close(s, true); // protocol violation: we cannot find the next frame boundary any more
                    return;
                }
                if (!handle(s, type, in, start + 3)) {
                    s.engineFull = true; // keep this frame, retry once the engine has room
                    backpressurePauses.incrementAndGet();
                    break;
                }
                in.position(start + 2 + length);
                framesIn.incrementAndGet();
            }
        } finally {
            if (!s.closed) in.compact();
        }
    }

    /** @return false if the engine was full and the frame must be retried later */
    private boolean handle(Session s, byte type, ByteBuffer b, int body) {
        if (type == Protocol.LOGIN) {
            long account = b.getLong(body);
            boolean ok = s.accountId == 0 && account > 0 && accountExists.test(account);
            if (ok) s.accountId = account;
            ByteBuffer out = reserve(s, Protocol.LOGIN_ACK);
            if (out != null) out.put((byte) (ok ? 1 : 0));
            return true;
        }
        if (s.accountId == 0) {
            sendReject(s, 0, 0, REJECT_NOT_LOGGED_IN);
            return true;
        }
        switch (type) {
            case Protocol.NEW_ORDER -> {
                long clientOrderId = b.getLong(body);
                int symbolId = b.getInt(body + 8);
                int side = b.get(body + 12);
                int orderType = b.get(body + 13);
                long price = b.getLong(body + 14);
                long qty = b.getLong(body + 22);
                if (side < 0 || side > 1 || orderType < 0 || orderType >= OrderType.values().length) {
                    sendReject(s, clientOrderId, 0, REJECT_BAD_FIELD);
                    return true;
                }
                long orderId = orderIds.incrementAndGet(); // a failed submit leaves a harmless gap in ids
                if (!core.trySubmitNewOrder(orderId, s.accountId, symbolId, Side.of(side), OrderType.of(orderType),
                        price, qty)) {
                    return false;
                }
                routes.put(orderId, new Route(s, clientOrderId, symbolId));
            }
            case Protocol.CANCEL -> {
                long orderId = b.getLong(body);
                Route r = routes.get(orderId);
                if (r == null || r.session != s) {
                    sendReject(s, 0, orderId, REJECT_NOT_YOUR_ORDER);
                    return true;
                }
                return core.trySubmitCancel(orderId, r.symbolId);
            }
            case Protocol.MODIFY -> {
                long orderId = b.getLong(body);
                Route r = routes.get(orderId);
                if (r == null || r.session != s) {
                    sendReject(s, 0, orderId, REJECT_NOT_YOUR_ORDER);
                    return true;
                }
                return core.trySubmitModify(orderId, r.symbolId, b.getLong(body + 12), b.getLong(body + 20));
            }
            default -> sendReject(s, 0, 0, REJECT_BAD_FIELD);
        }
        return true;
    }

    private void drainOutbound() {
        try {
            outbound.drain(this::route, 4096);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void route(EngineEvent e, long seq, boolean end) {
        switch (e.type) {
            case ACCEPTED -> {
                Route r = routes.get(e.orderId);
                if (r == null) return; // submitted through REST, or by another gateway
                r.accepted = true;
                ByteBuffer out = reserve(r.session, Protocol.ACCEPTED);
                if (out != null) out.putLong(r.clientOrderId).putLong(e.orderId);
            }
            case REJECTED -> {
                Route r = routes.get(e.orderId);
                if (r == null) return;
                if (!r.accepted) {
                    // the new order itself was rejected: it will never trade. (A rejected modify or cancel of a
                    // live order leaves the order, and its route, alone.)
                    routes.remove(e.orderId);
                }
                sendReject(r.session, r.clientOrderId, e.orderId, (byte) e.rejectReason.ordinal());
            }
            case TRADE -> {
                fill(e.buyOrderId, e, e.buyRemaining);
                fill(e.sellOrderId, e, e.sellRemaining);
            }
            case CANCELED -> {
                Route r = e.cancelReason == CancelReason.REPLACED ? routes.get(e.orderId) : routes.remove(e.orderId);
                if (r == null) return;
                ByteBuffer out = reserve(r.session, Protocol.CANCELED);
                if (out != null) out.putLong(e.orderId).putLong(e.quantity).put((byte) e.cancelReason.ordinal());
            }
            case MODIFIED -> {
                Route r = routes.get(e.orderId);
                if (r == null) return;
                ByteBuffer out = reserve(r.session, Protocol.MODIFIED);
                if (out != null) out.putLong(e.orderId).putLong(e.price).putLong(e.quantity);
            }
        }
    }

    private void fill(long orderId, EngineEvent e, long remaining) {
        Route r = remaining == 0 ? routes.remove(orderId) : routes.get(orderId);
        if (r == null) return;
        ByteBuffer out = reserve(r.session, Protocol.FILL);
        if (out != null) out.putLong(orderId).putLong(e.tradeId).putLong(e.price).putLong(e.quantity).putLong(remaining);
    }

    private void sendReject(Session s, long clientOrderId, long orderId, byte reason) {
        ByteBuffer out = reserve(s, Protocol.REJECTED);
        if (out != null) out.putLong(clientOrderId).putLong(orderId).put(reason);
    }

    /**
     * Make room for one outgoing frame, write its header, and return the buffer positioned at the body.
     * Returns null if the session is (or just got) closed.
     */
    private ByteBuffer reserve(Session s, byte type) {
        if (s.closed) return null;
        int need = Protocol.frameLength(type);
        if (s.out.remaining() < need) {
            flush(s);
            if (s.out.remaining() < need) {
                slowConsumerDisconnects.incrementAndGet();
                close(s, true);
                return null;
            }
        }
        Protocol.header(s.out, type);
        framesOut.incrementAndGet();
        if (!s.dirty) {
            s.dirty = true;
            dirty.add(s);
        }
        if (!s.readPaused && s.out.position() > OUT_HIGH_WATER) {
            s.readPaused = true; // stop taking new orders from a client that is not reading its responses
            updateInterest(s);
        }
        return s.out;
    }

    private void flushDirty() {
        for (Session s : dirty) {
            s.dirty = false;
            flush(s);
        }
        dirty.clear();
    }

    private void flush(Session s) {
        if (s.closed) return;
        try {
            s.out.flip();
            s.channel.write(s.out); // may write only part: the socket send buffer is full
            s.out.compact();
            if (s.readPaused && s.out.position() < OUT_HIGH_WATER / 2) s.readPaused = false;
            updateInterest(s);
        } catch (IOException e) {
            close(s, true);
        }
    }

    private void updateInterest(Session s) {
        if (!s.key.isValid()) return;
        int ops = (s.readPaused ? 0 : SelectionKey.OP_READ) | (s.out.position() > 0 ? SelectionKey.OP_WRITE : 0);
        if (s.key.interestOps() != ops) s.key.interestOps(ops);
    }

    private void close(Session s, boolean cancelOrders) {
        if (s.closed) return;
        s.closed = true;
        s.key.cancel();
        try {
            s.channel.close();
        } catch (IOException ignored) {
            // closing anyway
        }
        sessions.remove(s);
        connectionCount = sessions.size();
        if (cancelOrders && cancelOnDisconnect) {
            // routes has no per-session index; a full scan on disconnect is fine (rare, off the hot path)
            List<long[]> mine = new ArrayList<>();
            routes.forEach((orderId, r) -> {
                if (r.session == s) mine.add(new long[]{orderId, r.symbolId});
            });
            for (long[] o : mine) {
                core.submitCancel(o[0], (int) o[1]); // may wait briefly if the engine is full
            }
        }
    }

    // ------------------------------------------------------------------------------- status

    public int connections() {
        return connectionCount;
    }

    public long framesIn() {
        return framesIn.get();
    }

    public long framesOut() {
        return framesOut.get();
    }

    public long slowConsumerDisconnects() {
        return slowConsumerDisconnects.get();
    }

    public long backpressurePauses() {
        return backpressurePauses.get();
    }

    @Override
    public void close() throws IOException {
        running = false;
        selector.wakeup();
        try {
            ioThread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        server.close();
        selector.close();
    }
}
