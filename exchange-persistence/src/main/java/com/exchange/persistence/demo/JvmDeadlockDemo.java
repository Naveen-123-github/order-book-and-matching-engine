package com.exchange.persistence.demo;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The same deadlock, one level down: two Java threads, two {@link ReentrantLock}s, opposite order.
 * Unlike InnoDB the JVM does not break deadlocks; it can only report them. {@link ThreadMXBean#findDeadlockedThreads()}
 * walks the lock-ownership graph and returns the threads stuck in a cycle (what {@code jstack} prints).
 *
 * <p>Deadlock needs all four Coffman conditions: mutual exclusion, hold and wait, no preemption, circular wait.
 * The fixes break one each: lock ordering breaks circular wait; {@code tryLock(timeout)} with back-off breaks
 * hold-and-wait.
 */
public final class JvmDeadlockDemo {

    public record Outcome(boolean completed, List<String> deadlockedThreads) {
    }

    public enum Strategy { NAIVE, ORDERED, TRY_LOCK_WITH_TIMEOUT }

    public static Outcome run(Strategy strategy) throws InterruptedException {
        ReentrantLock accountA = new ReentrantLock();
        ReentrantLock accountB = new ReentrantLock();
        CountDownLatch bothHoldFirst = new CountDownLatch(2);
        CountDownLatch done = new CountDownLatch(2);
        Thread t1 = new Thread(() -> transfer(strategy, accountA, accountB, 1, 2, bothHoldFirst, done), "transfer-A-to-B");
        Thread t2 = new Thread(() -> transfer(strategy, accountB, accountA, 2, 1, bothHoldFirst, done), "transfer-B-to-A");
        t1.setDaemon(true);
        t2.setDaemon(true);
        t1.start();
        t2.start();
        boolean completed = done.await(2, TimeUnit.SECONDS);
        List<String> stuck = new ArrayList<>();
        if (!completed) {
            ThreadMXBean mx = ManagementFactory.getThreadMXBean();
            long[] ids = mx.findDeadlockedThreads();
            if (ids != null) {
                for (ThreadInfo info : mx.getThreadInfo(ids)) {
                    stuck.add(info.getThreadName() + " waits for " + info.getLockName() + " held by " + info.getLockOwnerName());
                }
            }
            // a deadlocked thread cannot be stopped cleanly; they are daemons, so the JVM can still exit
        }
        return new Outcome(completed, stuck);
    }

    private static void transfer(Strategy strategy, ReentrantLock from, ReentrantLock to, int fromId, int toId,
                                 CountDownLatch bothHoldFirst, CountDownLatch done) {
        try {
            switch (strategy) {
                case NAIVE -> {
                    from.lock();
                    bothHoldFirst.countDown();
                    bothHoldFirst.await();
                    to.lock(); // blocks forever
                    to.unlock();
                    from.unlock();
                }
                case ORDERED -> {
                    ReentrantLock first = fromId < toId ? from : to;
                    ReentrantLock second = fromId < toId ? to : from;
                    first.lock();
                    try {
                        second.lock();
                        second.unlock();
                    } finally {
                        first.unlock();
                    }
                }
                case TRY_LOCK_WITH_TIMEOUT -> {
                    boolean waitedOnce = false;
                    while (true) {
                        from.lock();
                        try {
                            if (!waitedOnce) {
                                bothHoldFirst.countDown();
                                bothHoldFirst.await(); // force the bad interleaving the first time
                                waitedOnce = true;
                            }
                            if (to.tryLock(10 + (long) (Math.random() * 20), TimeUnit.MILLISECONDS)) {
                                to.unlock();
                                break;
                            }
                        } finally {
                            from.unlock(); // give up what we hold, back off, retry: no hold-and-wait
                        }
                        Thread.sleep((long) (Math.random() * 10));
                    }
                }
            }
            done.countDown();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
