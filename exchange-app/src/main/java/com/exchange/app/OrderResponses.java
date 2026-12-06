package com.exchange.app;

import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.engine.EngineEvent;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lets a REST call wait for the result of the command it submitted. The engine is asynchronous: the HTTP thread
 * puts a command on the input ring and returns; the outcome arrives later as events on the dispatcher thread.
 * We register a future keyed by order id, and the dispatcher completes it with the command's events
 * (accepted/rejected, fills, cancel of an IOC remainder...). All events of one command are contiguous in the
 * output stream, so the future completes when the next command's events begin or the batch ends.
 */
final class OrderResponses implements EventHandler<EngineEvent> {
    private static final class Pending {
        final CompletableFuture<Map<String, Object>> future = new CompletableFuture<>();
        final List<Map<String, Object>> events = new ArrayList<>();
        long sequence = -1;
    }

    private final ConcurrentHashMap<Long, Pending> pending = new ConcurrentHashMap<>();
    private Pending current; // dispatcher thread only

    CompletableFuture<Map<String, Object>> register(long orderId) {
        Pending p = new Pending();
        pending.put(orderId, p);
        return p.future;
    }

    void forget(long orderId) {
        pending.remove(orderId);
    }

    @Override
    public void onEvent(EngineEvent e, long seq, boolean endOfBatch) {
        if (current != null && current.sequence != e.sequence) finish();
        if (current == null) {
            long id = e.type == EngineEvent.Type.TRADE
                    ? (pending.containsKey(e.buyOrderId) ? e.buyOrderId : e.sellOrderId) : e.orderId;
            Pending p = pending.remove(id);
            if (p != null) {
                p.sequence = e.sequence;
                current = p;
            }
        }
        if (current != null) current.events.add(describe(e));
        if (endOfBatch && current != null) finish();
    }

    private void finish() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("sequence", current.sequence);
        result.put("events", current.events);
        current.future.complete(result);
        current = null;
    }

    static Map<String, Object> describe(EngineEvent e) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", e.type.name());
        switch (e.type) {
            case ACCEPTED -> { m.put("orderId", e.orderId); m.put("side", e.side.name()); m.put("price", e.price); m.put("quantity", e.quantity); }
            case REJECTED -> { m.put("orderId", e.orderId); m.put("reason", e.rejectReason.name()); }
            case TRADE -> { m.put("tradeId", e.tradeId); m.put("price", e.price); m.put("quantity", e.quantity);
                m.put("buyOrderId", e.buyOrderId); m.put("sellOrderId", e.sellOrderId); }
            case CANCELED -> { m.put("orderId", e.orderId); m.put("quantity", e.quantity); m.put("reason", e.cancelReason.name()); }
            case MODIFIED -> { m.put("orderId", e.orderId); m.put("price", e.price); m.put("remaining", e.quantity); }
        }
        return m;
    }
}
