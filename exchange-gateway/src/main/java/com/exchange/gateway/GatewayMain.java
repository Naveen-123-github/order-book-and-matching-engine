package com.exchange.gateway;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.concurrent.WaitStrategy;
import com.exchange.core.engine.ExchangeCore;
import com.exchange.core.engine.ExecutionListener;
import com.exchange.core.engine.MatchingEngine;
import com.exchange.core.journal.Journal;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Engine + gateway only, no database, for gateway load tests:
 * {@code java -cp ... com.exchange.gateway.GatewayMain --port=9001 --wait=BUSY_SPIN}
 * Accounts 1..100000 are accepted.
 */
public final class GatewayMain {
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(arg(args, "port", "9001"));
        WaitStrategy wait = WaitStrategy.valueOf(arg(args, "wait", "YIELDING"));
        List<SymbolConfig> symbols = List.of(
                new SymbolConfig(0, "S0", 5_000, 15_000, BookType.ARRAY), new SymbolConfig(1, "S1", 5_000, 15_000, BookType.ARRAY),
                new SymbolConfig(2, "S2", 5_000, 15_000, BookType.ARRAY), new SymbolConfig(3, "S3", 5_000, 15_000, BookType.ARRAY));
        ExchangeCore core = new ExchangeCore(new MatchingEngine(symbols, 1 << 20, ExecutionListener.NO_OP), Journal.NONE, 0,
                new ExchangeCore.Config(1 << 16, 1 << 18, 1024, wait, wait));
        GatewayServer gw = new GatewayServer(core, new AtomicLong(), a -> a <= 100_000, port, true);
        core.subscribe(gw).start();
        gw.start();
        System.out.println("gateway listening on " + gw.port());
        while (true) {
            Thread.sleep(5_000);
            System.out.printf("connections=%d in=%,d out=%,d pauses=%,d slowConsumers=%d engineSeq=%,d%n", gw.connections(),
                    gw.framesIn(), gw.framesOut(), gw.backpressurePauses(), gw.slowConsumerDisconnects(),
                    core.processedSequence());
        }
    }

    static String arg(String[] args, String name, String dflt) {
        for (String a : args) if (a.startsWith("--" + name + "=")) return a.substring(name.length() + 3);
        return dflt;
    }
}
