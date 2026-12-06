package com.exchange.core.util;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;

class LongObjectHashMapTest {

    @Test
    void behavesLikeHashMapUnderRandomOperations() {
        SplittableRandom rnd = new SplittableRandom(42);
        LongObjectHashMap<String> map = new LongObjectHashMap<>(4);
        Map<Long, String> expected = new HashMap<>();
        for (int i = 0; i < 1_000_000; i++) {
            long key = rnd.nextLong(-2_000, 2_000); // small key space forces collisions and long probe runs
            switch (rnd.nextInt(3)) {
                case 0 -> assertEquals(expected.put(key, "v" + i), map.put(key, "v" + i));
                case 1 -> assertEquals(expected.remove(key), map.remove(key));
                default -> assertEquals(expected.get(key), map.get(key));
            }
            assertEquals(expected.size(), map.size());
        }
        for (Map.Entry<Long, String> e : expected.entrySet()) {
            assertEquals(e.getValue(), map.get(e.getKey()));
        }
    }
}
