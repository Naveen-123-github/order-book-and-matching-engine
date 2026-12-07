package com.exchange.app;

import com.exchange.core.book.SymbolConfig;
import com.exchange.core.domain.OrderType;
import com.exchange.core.domain.Side;
import com.exchange.persistence.ReconciliationService;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import io.javalin.http.staticfiles.Location;
import io.javalin.websocket.WsContext;
import io.prometheus.client.exporter.common.TextFormat;

import java.io.StringWriter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * REST + WebSocket API and the dashboard. Runs on Jetty's thread pool, entirely off the critical path: reads come
 * from {@link MarketDataView} snapshots (immutable, lock-free) or MySQL, and writes go through the same input ring
 * as the TCP gateway using the non-blocking submit (503 when the engine is saturated instead of piling up threads).
 *
 * <p>Demo only: there is no authentication; the account id is taken from the request.
 */
final class HttpApi implements AutoCloseable {
    record OrderRequest(long accountId, String symbol, String side, String type, Long price, long quantity) {
    }

    record ModifyRequest(String symbol, long price, long quantity) {
    }

    private final ExchangeApp app;
    private final OrderResponses responses = new OrderResponses();
    private final Set<WsContext> sockets = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService broadcaster = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "ws-broadcast");
        t.setDaemon(true);
        return t;
    });
    private Javalin javalin;

    HttpApi(ExchangeApp app) {
        this.app = app;
        app.core.subscribe(responses);
    }

    HttpApi start(int port) {
        javalin = Javalin.create(cfg -> {
            cfg.showJavalinBanner = false;
            cfg.staticFiles.add("/public", Location.CLASSPATH);
        });
        javalin.exception(IllegalArgumentException.class, (e, ctx) -> error(ctx, HttpStatus.BAD_REQUEST, e.getMessage()));
        javalin.exception(Exception.class, (e, ctx) -> error(ctx, HttpStatus.INTERNAL_SERVER_ERROR, String.valueOf(e)));

        javalin.get("/api/health", this::health);
        javalin.get("/api/symbols", ctx -> ctx.json(app.config.symbols()));
        javalin.get("/api/book/{symbol}", ctx -> ctx.json(snapshot(ctx.pathParam("symbol"))));
        javalin.get("/api/market", ctx -> ctx.json(app.marketData.all()));
        javalin.post("/api/orders", this::newOrder);
        javalin.delete("/api/orders/{id}", this::cancel);
        javalin.put("/api/orders/{id}", this::modify);
        javalin.get("/api/stats", ctx -> ctx.json(stats()));
        javalin.get("/metrics", this::metrics);

        // MySQL-backed queries (the system of record)
        javalin.get("/api/orders/{id}", ctx -> ctx.json(requireDb().order(id(ctx))));
        javalin.get("/api/orders/{id}/trades", ctx -> ctx.json(requireDb().tradesOfOrder(id(ctx))));
        javalin.get("/api/trades/{symbol}", ctx -> ctx.json(requireDb().recentTrades(symbol(ctx.pathParam("symbol")).symbolId(),
                ctx.queryParamAsClass("limit", Integer.class).getOrDefault(50))));
        javalin.get("/api/accounts/{id}/orders", ctx -> ctx.json(requireDb().openOrders(id(ctx))));
        javalin.get("/api/accounts/{id}/balances", ctx -> ctx.json(requireDb().balances(id(ctx))));
        javalin.get("/api/accounts/{id}/statement", ctx -> ctx.json(requireDb().statement(id(ctx),
                ctx.queryParamAsClass("asset", String.class).getOrDefault("INR"))));
        javalin.get("/api/reconciliation", ctx -> {
            requireDb();
            List<String> problems = new ReconciliationService(app.db.dataSource()).run();
            ctx.json(Map.of("ok", problems.isEmpty(), "problems", problems));
        });

        javalin.ws("/ws/market", ws -> {
            ws.onConnect(ctx -> {
                ctx.enableAutomaticPings();
                sockets.add(ctx);
                ctx.send(app.marketData.all());
            });
            ws.onClose(ctx -> sockets.remove(ctx));
            ws.onError(ctx -> sockets.remove(ctx));
        });
        // Conflation: clients get the latest state at most every 200 ms, however fast the market moves. A slow
        // browser can never make the exchange buffer an unbounded backlog of updates for it.
        broadcaster.scheduleAtFixedRate(this::broadcast, 200, 200, TimeUnit.MILLISECONDS);
        javalin.start(port);
        return this;
    }

    private long lastBroadcastSequence = -1;

    private void broadcast() {
        try {
            long seq = app.core.dispatchedSequence();
            if (seq == lastBroadcastSequence || sockets.isEmpty()) return;
            lastBroadcastSequence = seq;
            Map<String, Object> msg = new LinkedHashMap<>();
            msg.put("market", app.marketData.all());
            msg.put("stats", stats());
            for (WsContext ctx : sockets) {
                if (ctx.session.isOpen()) ctx.send(msg);
                else sockets.remove(ctx);
            }
        } catch (Exception e) {
            // never let one failure kill the scheduled task
            System.err.println("broadcast failed: " + e);
        }
    }

    private void health(Context ctx) {
        Throwable failure = app.core.failure();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", failure == null ? "UP" : "DOWN");
        m.put("sequence", app.core.processedSequence());
        if (failure != null) m.put("failure", failure.toString());
        ctx.status(failure == null ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE).json(m);
    }

    private void newOrder(Context ctx) throws Exception {
        OrderRequest r = ctx.bodyAsClass(OrderRequest.class);
        SymbolConfig s = symbol(r.symbol());
        if (!app.accounts.contains(r.accountId())) throw new IllegalArgumentException("unknown account " + r.accountId());
        Side side = Side.valueOf(r.side().toUpperCase());
        OrderType type = OrderType.valueOf(r.type() == null ? "LIMIT" : r.type().toUpperCase());
        long price = type.hasLimitPrice() ? requirePrice(r.price()) : 0;
        long orderId = app.orderIds.incrementAndGet();
        var future = responses.register(orderId);
        if (!app.core.trySubmitNewOrder(orderId, r.accountId(), s.symbolId(), side, type, price, r.quantity())) {
            responses.forget(orderId);
            error(ctx, HttpStatus.SERVICE_UNAVAILABLE, "engine busy, retry");
            return;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("orderId", orderId);
        out.putAll(future.get(5, TimeUnit.SECONDS));
        ctx.status(HttpStatus.CREATED).json(out);
    }

    private void cancel(Context ctx) {
        SymbolConfig s = symbol(ctx.queryParam("symbol"));
        if (!app.core.trySubmitCancel(id(ctx), s.symbolId())) {
            error(ctx, HttpStatus.SERVICE_UNAVAILABLE, "engine busy, retry");
            return;
        }
        ctx.status(HttpStatus.ACCEPTED).json(Map.of("orderId", id(ctx), "status", "CANCEL_SUBMITTED"));
    }

    private void modify(Context ctx) {
        ModifyRequest r = ctx.bodyAsClass(ModifyRequest.class);
        SymbolConfig s = symbol(r.symbol());
        if (!app.core.trySubmitModify(id(ctx), s.symbolId(), r.price(), r.quantity())) {
            error(ctx, HttpStatus.SERVICE_UNAVAILABLE, "engine busy, retry");
            return;
        }
        ctx.status(HttpStatus.ACCEPTED).json(Map.of("orderId", id(ctx), "status", "MODIFY_SUBMITTED"));
    }

    private Map<String, Object> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("engineSequence", app.core.processedSequence());
        m.put("trades", app.core.engine().lastTradeId());
        m.put("restingOrders", app.marketData.restingOrders());
        m.put("journalCommitted", app.journal.committedSequence());
        m.put("commandsPerCommit", Math.round(app.core.processor().averageBatchSize() * 10) / 10.0);
        m.put("gatewayConnections", app.gateway.connections());
        m.put("snapshotSequence", app.snapshots.lastWrittenSequence());
        m.put("recoveryMillis", app.recovery.millis());
        if (app.persister != null) {
            m.put("dbPersistedSequence", app.persister.persistedSequence());
            m.put("dbQueueDepth", app.persister.queueDepth());
            m.put("settledTrades", app.settlement.settledCount());
        }
        return m;
    }

    private void metrics(Context ctx) throws Exception {
        StringWriter w = new StringWriter();
        TextFormat.write004(w, app.metrics.registry.metricFamilySamples());
        ctx.contentType(TextFormat.CONTENT_TYPE_004).result(w.toString());
    }

    private MarketDataView.Snapshot snapshot(String symbol) {
        return app.marketData.snapshot(symbol(symbol).symbol());
    }

    private SymbolConfig symbol(String name) {
        SymbolConfig s = name == null ? null : app.config.symbol(name);
        if (s == null) throw new IllegalArgumentException("unknown symbol " + name);
        return s;
    }

    private static long requirePrice(Long price) {
        if (price == null) throw new IllegalArgumentException("price is required for this order type");
        return price;
    }

    private static long id(Context ctx) {
        return ctx.pathParamAsClass("id", Long.class).get();
    }

    private com.exchange.persistence.QueryService requireDb() {
        if (app.queries == null) throw new IllegalArgumentException("database disabled (EXCHANGE_DB_ENABLED=false)");
        return app.queries;
    }

    private static void error(Context ctx, HttpStatus status, String message) {
        ctx.status(status).json(Map.of("error", message == null ? status.name() : message));
    }

    int port() {
        return javalin.port();
    }

    @Override
    public void close() {
        broadcaster.shutdownNow();
        if (javalin != null) javalin.stop();
    }
}
