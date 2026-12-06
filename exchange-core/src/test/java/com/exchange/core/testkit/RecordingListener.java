package com.exchange.core.testkit;

import com.exchange.core.domain.CancelReason;
import com.exchange.core.domain.RejectReason;
import com.exchange.core.domain.Side;
import com.exchange.core.engine.ExecutionListener;

import java.util.ArrayList;
import java.util.List;

/** Records every engine event as a canonical string so two engines can be compared event by event. */
public final class RecordingListener implements ExecutionListener {
    public final List<String> events = new ArrayList<>();

    @Override
    public void onAccepted(long s, long o, long a, int sym, Side side, long p, long q) {
        events.add("ACK seq=" + s + " id=" + o + " acct=" + a + " sym=" + sym + " " + side + " " + q + "@" + p);
    }

    @Override
    public void onRejected(long s, long o, int sym, RejectReason r) {
        events.add("REJ seq=" + s + " id=" + o + " sym=" + sym + " " + r);
    }

    @Override
    public void onTrade(long s, long t, int sym, long p, long q, Side ag, long bo, long ba, long so, long sa,
                        long br, long sr) {
        events.add("TRD seq=" + s + " trade=" + t + " sym=" + sym + " " + q + "@" + p + " aggr=" + ag
                + " buy=" + bo + "/" + ba + " left " + br + " sell=" + so + "/" + sa + " left " + sr);
    }

    @Override
    public void onCanceled(long s, long o, int sym, long q, CancelReason r) {
        events.add("CXL seq=" + s + " id=" + o + " sym=" + sym + " qty=" + q + " " + r);
    }

    @Override
    public void onModified(long s, long o, int sym, long p, long r) {
        events.add("MOD seq=" + s + " id=" + o + " sym=" + sym + " " + r + "@" + p);
    }

    public List<String> trades() {
        return events.stream().filter(e -> e.startsWith("TRD")).toList();
    }

    public void clear() {
        events.clear();
    }
}
