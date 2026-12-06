package com.exchange.core.engine;

import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;

/**
 * Output side of the engine. Primitive arguments only, so reporting an event allocates nothing.
 * Implementations must not call back into the engine.
 */
public interface ExecutionListener {

    void onAccepted(long sequence, long orderId, long accountId, int symbolId, Side side, long price, long quantity);

    void onRejected(long sequence, long orderId, int symbolId, RejectReason reason);

    /**
     * A trade always happens at the resting (maker) order's price: the aggressor asked for "this price or
     * better" and the maker was there first.
     */
    void onTrade(long sequence, long tradeId, int symbolId, long price, long quantity, Side aggressorSide,
                 long buyOrderId, long buyAccountId, long sellOrderId, long sellAccountId,
                 long buyRemaining, long sellRemaining);

    void onCanceled(long sequence, long orderId, int symbolId, long canceledQuantity, CancelReason reason);

    /** Size or price changed in place (only for size reductions, which keep time priority). */
    void onModified(long sequence, long orderId, int symbolId, long newPrice, long newRemaining);

    ExecutionListener NO_OP = new ExecutionListener() {
        public void onAccepted(long s, long o, long a, int sym, Side side, long p, long q) { }
        public void onRejected(long s, long o, int sym, RejectReason r) { }
        public void onTrade(long s, long t, int sym, long p, long q, Side ag, long bo, long ba, long so, long sa,
                            long br, long sr) { }
        public void onCanceled(long s, long o, int sym, long q, CancelReason r) { }
        public void onModified(long s, long o, int sym, long p, long r) { }
    };
}
