package com.exchange.app;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.journal.SyncPolicy;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Everything configurable, read from environment variables (12-factor style), with local defaults. */
public record AppConfig(
        Path dataDir,
        int gatewayPort,
        int httpPort,
        boolean dbEnabled,
        String journalKind,
        SyncPolicy syncPolicy,
        long snapshotEveryCommands,
        int demoAccounts,
        int settlementWorkers,
        WaitStrategy waitStrategy,
        List<SymbolConfig> symbols) {

    /** Prices are in paise: a band of Rs 500.00 to Rs 5,000.00. */
    public static final List<SymbolConfig> DEFAULT_SYMBOLS = List.of(
            new SymbolConfig(0, "INFY", 50_000, 500_000, BookType.ARRAY),
            new SymbolConfig(1, "TCS", 50_000, 500_000, BookType.ARRAY),
            new SymbolConfig(2, "HDFCBANK", 50_000, 500_000, BookType.ARRAY),
            new SymbolConfig(3, "RELIANCE", 50_000, 500_000, BookType.ARRAY));

    public static AppConfig fromEnv() {
        Map<String, String> env = System.getenv();
        return new AppConfig(
                Path.of(env.getOrDefault("EXCHANGE_DATA_DIR", "data/exchange")),
                Integer.parseInt(env.getOrDefault("EXCHANGE_GATEWAY_PORT", "9001")),
                Integer.parseInt(env.getOrDefault("EXCHANGE_HTTP_PORT", "8080")),
                Boolean.parseBoolean(env.getOrDefault("EXCHANGE_DB_ENABLED", "true")),
                env.getOrDefault("EXCHANGE_JOURNAL", "channel"),
                SyncPolicy.valueOf(env.getOrDefault("EXCHANGE_SYNC", "BATCH")),
                Long.parseLong(env.getOrDefault("EXCHANGE_SNAPSHOT_EVERY", "1000000")),
                Integer.parseInt(env.getOrDefault("EXCHANGE_DEMO_ACCOUNTS", "100")),
                Integer.parseInt(env.getOrDefault("EXCHANGE_SETTLEMENT_WORKERS", "1")),
                WaitStrategy.valueOf(env.getOrDefault("EXCHANGE_WAIT", "YIELDING")),
                DEFAULT_SYMBOLS);
    }

    public SymbolConfig symbol(String name) {
        for (SymbolConfig s : symbols) if (s.symbol().equalsIgnoreCase(name)) return s;
        return null;
    }
}
