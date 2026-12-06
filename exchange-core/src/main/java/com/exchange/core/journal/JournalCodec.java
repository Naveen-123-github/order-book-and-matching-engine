package com.exchange.core.journal;

import com.exchange.core.domain.Command;
import com.exchange.core.domain.CommandType;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.Side;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * On-disk record format (big endian):
 * <pre>
 *   int   length      payload length (0 marks the clean end of a preallocated segment)
 *   int   crc32c      checksum of the payload: detects torn writes and bit rot
 *   ----- payload (47 bytes) -----
 *   long  sequence
 *   byte  commandType
 *   long  orderId
 *   long  accountId
 *   int   symbolId
 *   byte  side        (-1 = none)
 *   byte  orderType   (-1 = none)
 *   long  price
 *   long  quantity
 * </pre>
 * A crash can leave the last record half written (a "torn write"). Its length or checksum will not match,
 * and recovery cuts the file there.
 */
public final class JournalCodec {
    public static final int HEADER = 8;
    public static final int PAYLOAD = 47;
    public static final int RECORD = HEADER + PAYLOAD;

    private final CRC32C crc = new CRC32C();

    /** Write one record at the buffer's position. The buffer must have {@link #RECORD} bytes remaining. */
    public void encode(Command c, ByteBuffer buf) {
        int start = buf.position();
        buf.putInt(PAYLOAD);
        buf.putInt(0); // checksum placeholder
        int payloadStart = buf.position();
        buf.putLong(c.sequence);
        buf.put((byte) c.type.ordinal());
        buf.putLong(c.orderId);
        buf.putLong(c.accountId);
        buf.putInt(c.symbolId);
        buf.put(c.side == null ? -1 : (byte) c.side.ordinal());
        buf.put(c.orderType == null ? -1 : (byte) c.orderType.ordinal());
        buf.putLong(c.price);
        buf.putLong(c.quantity);
        crc.reset();
        crc.update(buf.slice(payloadStart, PAYLOAD));
        buf.putInt(start + 4, (int) crc.getValue());
    }

    public enum Result { OK, END, TORN }

    /**
     * Read the record at the buffer's position into {@code c}. On OK the position moves past the record;
     * otherwise it is left unchanged.
     */
    public Result decode(ByteBuffer buf, Command c) {
        int start = buf.position();
        if (buf.remaining() < HEADER) {
            return buf.remaining() == 0 || allZero(buf) ? Result.END : Result.TORN;
        }
        int length = buf.getInt(start);
        int checksum = buf.getInt(start + 4);
        if (length == 0 && checksum == 0) {
            return Result.END; // zero-filled tail of a preallocated (mmap) segment
        }
        if (length != PAYLOAD || buf.remaining() < RECORD) {
            return Result.TORN;
        }
        crc.reset();
        crc.update(buf.slice(start + HEADER, PAYLOAD));
        if ((int) crc.getValue() != checksum) {
            return Result.TORN;
        }
        buf.position(start + HEADER);
        c.sequence = buf.getLong();
        c.type = CommandType.of(buf.get());
        c.orderId = buf.getLong();
        c.accountId = buf.getLong();
        c.symbolId = buf.getInt();
        byte side = buf.get();
        byte type = buf.get();
        c.side = side < 0 ? null : Side.of(side);
        c.orderType = type < 0 ? null : OrderType.of(type);
        c.price = buf.getLong();
        c.quantity = buf.getLong();
        c.ingressNanos = 0;
        return Result.OK;
    }

    private static boolean allZero(ByteBuffer buf) {
        for (int i = buf.position(); i < buf.limit(); i++) {
            if (buf.get(i) != 0) return false;
        }
        return true;
    }
}
