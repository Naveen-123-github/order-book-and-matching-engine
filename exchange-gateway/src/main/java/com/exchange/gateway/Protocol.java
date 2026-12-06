package com.exchange.gateway;

import java.nio.ByteBuffer;

/**
 * Binary wire protocol: every message is a frame
 * <pre>
 *   short length   number of bytes after this field (type + body)
 *   byte  type
 *   body           fixed layout per type, big-endian
 * </pre>
 * Why binary and length-prefixed instead of JSON or text lines: fixed offsets parse with no allocation and no
 * scanning for delimiters, and the length tells the reader exactly when a whole frame has arrived. TCP is a
 * byte stream: one read() may return half a frame or three and a half frames, so framing is mandatory.
 *
 * <pre>
 * client -> gateway
 *   LOGIN      1   long accountId
 *   NEW_ORDER  2   long clientOrderId, int symbolId, byte side, byte orderType, long price, long quantity
 *   CANCEL     3   long orderId, int symbolId
 *   MODIFY     4   long orderId, int symbolId, long price, long quantity
 * gateway -> client
 *   LOGIN_ACK  101 byte ok (1/0)
 *   ACCEPTED   102 long clientOrderId, long orderId
 *   REJECTED   103 long clientOrderId (0 if unknown), long orderId, byte reason
 *   FILL       104 long orderId, long tradeId, long price, long quantity, long remaining
 *   CANCELED   105 long orderId, long quantity, byte reason
 *   MODIFIED   106 long orderId, long price, long remaining
 * </pre>
 */
public final class Protocol {
    public static final byte LOGIN = 1;
    public static final byte NEW_ORDER = 2;
    public static final byte CANCEL = 3;
    public static final byte MODIFY = 4;

    public static final byte LOGIN_ACK = 101;
    public static final byte ACCEPTED = 102;
    public static final byte REJECTED = 103;
    public static final byte FILL = 104;
    public static final byte CANCELED = 105;
    public static final byte MODIFIED = 106;

    public static final int HEADER = 3;

    private Protocol() {
    }

    /** Body length (excluding the 3-byte header) for each type, or -1 if unknown. */
    public static int bodyLength(byte type) {
        return switch (type) {
            case LOGIN -> 8;
            case NEW_ORDER -> 8 + 4 + 1 + 1 + 8 + 8;
            case CANCEL -> 8 + 4;
            case MODIFY -> 8 + 4 + 8 + 8;
            case LOGIN_ACK -> 1;
            case ACCEPTED -> 16;
            case REJECTED -> 17;
            case FILL -> 40;
            case CANCELED -> 17;
            case MODIFIED -> 24;
            default -> -1;
        };
    }

    public static void header(ByteBuffer b, byte type) {
        b.putShort((short) (1 + bodyLength(type)));
        b.put(type);
    }

    public static int frameLength(byte type) {
        return HEADER + bodyLength(type);
    }

    // --- client side encoders (used by the load generator and tests)

    public static void login(ByteBuffer b, long accountId) {
        header(b, LOGIN);
        b.putLong(accountId);
    }

    public static void newOrder(ByteBuffer b, long clientOrderId, int symbolId, int side, int orderType, long price,
                                long quantity) {
        header(b, NEW_ORDER);
        b.putLong(clientOrderId).putInt(symbolId).put((byte) side).put((byte) orderType).putLong(price).putLong(quantity);
    }

    public static void cancel(ByteBuffer b, long orderId, int symbolId) {
        header(b, CANCEL);
        b.putLong(orderId).putInt(symbolId);
    }

    public static void modify(ByteBuffer b, long orderId, int symbolId, long price, long quantity) {
        header(b, MODIFY);
        b.putLong(orderId).putInt(symbolId).putLong(price).putLong(quantity);
    }
}
