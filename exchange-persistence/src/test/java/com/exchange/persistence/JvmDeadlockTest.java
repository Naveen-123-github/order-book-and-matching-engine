package com.exchange.persistence;

import com.exchange.persistence.demo.JvmDeadlockDemo;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JvmDeadlockTest {

    @Test
    void naiveOrderDeadlocksAndIsDetected() throws Exception {
        JvmDeadlockDemo.Outcome o = JvmDeadlockDemo.run(JvmDeadlockDemo.Strategy.NAIVE);
        assertFalse(o.completed());
        assertEquals(2, o.deadlockedThreads().size(), o.deadlockedThreads().toString());
        o.deadlockedThreads().forEach(System.out::println);
    }

    @Test
    void lockOrderingPreventsDeadlock() throws Exception {
        assertTrue(JvmDeadlockDemo.run(JvmDeadlockDemo.Strategy.ORDERED).completed());
    }

    @Test
    void tryLockWithBackoffBreaksHoldAndWait() throws Exception {
        assertTrue(JvmDeadlockDemo.run(JvmDeadlockDemo.Strategy.TRY_LOCK_WITH_TIMEOUT).completed());
    }
}
