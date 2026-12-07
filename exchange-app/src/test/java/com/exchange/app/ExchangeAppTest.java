package com.exchange.app;

import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.journal.SyncPolicy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The whole application with MySQL switched off: REST in, engine, journal, market data, metrics, restart. */
class ExchangeAppTest {
    @TempDir
    Path dir;
    final HttpClient http = HttpClient.newHttpClient();

    AppConfig config() {
        return new AppConfig(dir, 0, 0, false, "channel", SyncPolicy.BATCH, 1_000_000, 10, 1,
                WaitStrategy.YIELDING, AppConfig.DEFAULT_SYMBOLS);
    }

    @Test
    void ordersTradeOverRestAndSurviveARestart() throws Exception {
        String bookBefore;
        try (ExchangeApp app = new ExchangeApp(config()).start()) {
            String base = "http://localhost:" + app.http.port();
            assertEquals(200, get(base + "/api/health").statusCode());

            HttpResponse<String> sell = post(base + "/api/orders",
                    "{\"accountId\":1,\"symbol\":\"INFY\",\"side\":\"SELL\",\"type\":\"LIMIT\",\"price\":150000,\"quantity\":100}");
            assertEquals(201, sell.statusCode(), sell.body());
            assertTrue(sell.body().contains("\"ACCEPTED\""), sell.body());

            HttpResponse<String> buy = post(base + "/api/orders",
                    "{\"accountId\":2,\"symbol\":\"INFY\",\"side\":\"BUY\",\"type\":\"LIMIT\",\"price\":150000,\"quantity\":40}");
            assertTrue(buy.body().contains("\"TRADE\"") && buy.body().contains("\"quantity\":40"), buy.body());

            HttpResponse<String> bad = post(base + "/api/orders",
                    "{\"accountId\":1,\"symbol\":\"INFY\",\"side\":\"BUY\",\"type\":\"LIMIT\",\"price\":1,\"quantity\":1}");
            assertTrue(bad.body().contains("PRICE_OUT_OF_BAND"), bad.body());
            assertEquals(400, post(base + "/api/orders",
                    "{\"accountId\":1,\"symbol\":\"NOPE\",\"side\":\"BUY\",\"price\":1,\"quantity\":1}").statusCode());
            assertEquals(400, post(base + "/api/orders",
                    "{\"accountId\":999,\"symbol\":\"INFY\",\"side\":\"BUY\",\"price\":100000,\"quantity\":1}").statusCode());

            app.core.awaitQuiescent(5_000);
            Thread.sleep(100);
            bookBefore = get(base + "/api/book/INFY").body();
            assertTrue(bookBefore.contains("\"price\":150000,\"quantity\":60,\"orders\":1"), bookBefore);
            String metrics = get(base + "/metrics").body();
            assertTrue(metrics.contains("exchange_engine_sequence 3.0"), metrics);
            assertTrue(metrics.contains("exchange_command_latency_seconds_count"));
            assertTrue(get(base + "/").body().contains("<title>Exchange dashboard</title>"));
            assertEquals(400, get(base + "/api/accounts/1/balances").statusCode(), "needs the database");
        }

        try (ExchangeApp app = new ExchangeApp(config()).start()) {
            String base = "http://localhost:" + app.http.port();
            assertEquals(3, app.recovery.lastSequence());
            String bookAfter = get(base + "/api/book/INFY").body();
            assertEquals(levels(bookBefore), levels(bookAfter),
                    "resting orders survive (last price, volume and the tape are in-memory only)");
            HttpResponse<String> buy = post(base + "/api/orders",
                    "{\"accountId\":3,\"symbol\":\"INFY\",\"side\":\"BUY\",\"type\":\"MARKET\",\"quantity\":60}");
            assertTrue(buy.body().contains("\"orderId\":4"), "order ids continue after the restart: " + buy.body());
            assertTrue(buy.body().contains("\"tradeId\":2"), "trade ids too: " + buy.body());
        }
    }

    static String levels(String book) {
        return book.substring(book.indexOf("\"bids\""), book.indexOf("\"trades\""));
    }

    HttpResponse<String> get(String url) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> post(String url, String json) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json)).build(), HttpResponse.BodyHandlers.ofString());
    }
}
