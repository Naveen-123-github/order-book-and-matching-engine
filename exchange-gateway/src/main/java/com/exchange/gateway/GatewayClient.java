package com.exchange.gateway;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;

/** Simple blocking client for the binary protocol (tests, load generator, demos). Not thread safe per direction. */
public final class GatewayClient implements AutoCloseable {

    /** A decoded server message. Field meaning depends on the type; see {@link Protocol}. */
    public record Message(byte type, long clientOrderId, long orderId, long tradeId, long price, long quantity,
                          long remaining, int reason) {
        @Override
        public String toString() {
            return switch (type) {
                case Protocol.LOGIN_ACK -> "LOGIN_ACK(" + (reason == 1) + ")";
                case Protocol.ACCEPTED -> "ACCEPTED(cid=" + clientOrderId + ", id=" + orderId + ")";
                case Protocol.REJECTED -> "REJECTED(cid=" + clientOrderId + ", id=" + orderId + ", reason=" + reason + ")";
                case Protocol.FILL -> "FILL(id=" + orderId + ", trade=" + tradeId + ", " + quantity + "@" + price
                        + ", left=" + remaining + ")";
                case Protocol.CANCELED -> "CANCELED(id=" + orderId + ", qty=" + quantity + ", reason=" + reason + ")";
                case Protocol.MODIFIED -> "MODIFIED(id=" + orderId + ", " + remaining + "@" + price + ")";
                default -> "UNKNOWN(" + type + ")";
            };
        }
    }

    private final SocketChannel channel;
    private final ByteBuffer out = ByteBuffer.allocateDirect(64 * 1024);
    private final ByteBuffer in = ByteBuffer.allocateDirect(256 * 1024);

    public GatewayClient(String host, int port) throws IOException {
        channel = SocketChannel.open(new InetSocketAddress(host, port));
        channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
        in.flip(); // start empty in read mode
    }

    public boolean login(long accountId) throws IOException {
        Protocol.login(out, accountId);
        flush();
        Message m = read();
        return m.type() == Protocol.LOGIN_ACK && m.reason() == 1;
    }

    public GatewayClient newOrder(long clientOrderId, int symbolId, int side, int orderType, long price, long qty) {
        ensureRoom(Protocol.frameLength(Protocol.NEW_ORDER));
        Protocol.newOrder(out, clientOrderId, symbolId, side, orderType, price, qty);
        return this;
    }

    public GatewayClient cancel(long orderId, int symbolId) {
        ensureRoom(Protocol.frameLength(Protocol.CANCEL));
        Protocol.cancel(out, orderId, symbolId);
        return this;
    }

    public GatewayClient modify(long orderId, int symbolId, long price, long qty) {
        ensureRoom(Protocol.frameLength(Protocol.MODIFY));
        Protocol.modify(out, orderId, symbolId, price, qty);
        return this;
    }

    /** Raw bytes, e.g. to test partial frames. */
    public void writeRaw(byte[] bytes) throws IOException {
        channel.write(ByteBuffer.wrap(bytes));
    }

    private void ensureRoom(int n) {
        if (out.remaining() < n) {
            try {
                flush();
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
    }

    public void flush() throws IOException {
        out.flip();
        while (out.hasRemaining()) channel.write(out); // blocks when TCP flow control closes the window
        out.clear();
    }

    /** Block until one complete message has arrived. */
    public Message read() throws IOException {
        while (true) {
            if (in.remaining() >= 2) {
                int len = in.getShort(in.position()) & 0xFFFF;
                if (in.remaining() >= 2 + len) {
                    return decode();
                }
            }
            in.compact();
            int n = channel.read(in);
            in.flip();
            if (n < 0) throw new EOFException("gateway closed the connection");
        }
    }

    private Message decode() {
        in.getShort();
        byte type = in.get();
        return switch (type) {
            case Protocol.LOGIN_ACK -> new Message(type, 0, 0, 0, 0, 0, 0, in.get());
            case Protocol.ACCEPTED -> new Message(type, in.getLong(), in.getLong(), 0, 0, 0, 0, 0);
            case Protocol.REJECTED -> new Message(type, in.getLong(), in.getLong(), 0, 0, 0, 0, in.get());
            case Protocol.FILL -> {
                long id = in.getLong(), trade = in.getLong(), price = in.getLong(), qty = in.getLong(), rem = in.getLong();
                yield new Message(type, 0, id, trade, price, qty, rem, 0);
            }
            case Protocol.CANCELED -> {
                long id = in.getLong(), qty = in.getLong();
                yield new Message(type, 0, id, 0, 0, qty, 0, in.get());
            }
            case Protocol.MODIFIED -> {
                long id = in.getLong(), price = in.getLong(), rem = in.getLong();
                yield new Message(type, 0, id, 0, price, 0, rem, 0);
            }
            default -> throw new IllegalStateException("unknown message type " + type);
        };
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
