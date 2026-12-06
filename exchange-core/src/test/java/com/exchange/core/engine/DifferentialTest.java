package com.exchange.core.engine;

import com.exchange.core.book.BookType;
import com.exchange.core.book.SymbolConfig;
import com.exchange.core.domain.Command;
import com.exchange.core.testkit.RandomCommands;
import com.exchange.core.testkit.RecordingListener;
import com.exchange.core.testkit.ReferenceEngine;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Differential ("model-based") test: run the same random command stream through the fast engine and the
 * naive {@link ReferenceEngine}, and require identical event streams and identical books.
 *
 * <p>Default size keeps CI fast. For a long soak run:
 * {@code mvn -pl exchange-core test -Dtest=DifferentialTest -Ddiff.commands=5000000 -Ddiff.seeds=20}
 */
class DifferentialTest {
    private static final int COMMANDS = Integer.getInteger("diff.commands", 200_000);
    private static final int SEEDS = Integer.getInteger("diff.seeds", 3);
    private static final int SYMBOLS = 3;

    @ParameterizedTest
    @EnumSource(BookType.class)
    void fastEngineMatchesReferenceEngine(BookType type) {
        List<SymbolConfig> symbols = List.of(
                new SymbolConfig(0, "AAA", 900, 1_100, type),
                new SymbolConfig(1, "BBB", 900, 1_100, type),
                new SymbolConfig(2, "CCC", 900, 1_100, type));
        long checked = 0;
        java.util.Map<String, Long> kinds = new java.util.TreeMap<>();
        for (long seed = 1; seed <= SEEDS; seed++) {
            RecordingListener fastOut = new RecordingListener();
            RecordingListener refOut = new RecordingListener();
            // small pool on purpose: exercises both the pooled and the allocate-on-empty paths
            MatchingEngine fast = new MatchingEngine(symbols, 256, fastOut);
            ReferenceEngine ref = new ReferenceEngine(symbols, refOut);
            RandomCommands gen = new RandomCommands(seed, SYMBOLS, 1_000);
            Command c = new Command();
            for (int i = 0; i < COMMANDS; i++) {
                gen.next(c);
                fast.onCommand(c);
                ref.onCommand(c);
                if (!fastOut.events.equals(refOut.events)) {
                    fail("seed=" + seed + " diverged at command #" + i + " " + c
                            + "\nfast: " + fastOut.events + "\nref:  " + refOut.events);
                }
                for (String e : fastOut.events) {
                    String k = e.substring(0, 3) + (e.startsWith("REJ") || e.startsWith("CXL") ? e.substring(e.lastIndexOf(' ')) : "");
                    kinds.merge(k, 1L, Long::sum);
                }
                fastOut.clear();
                refOut.clear();
                if (i % 5_000 == 0 || i == COMMANDS - 1) {
                    for (int s = 0; s < SYMBOLS; s++) {
                        assertEquals(ref.dump(s), fast.book(s).dump(), "book mismatch, seed=" + seed + " at #" + i);
                    }
                }
                checked++;
            }
        }
        System.out.printf("DifferentialTest[%s]: %,d commands identical across %d seeds, events %s%n", type, checked, SEEDS, kinds);
    }
}
