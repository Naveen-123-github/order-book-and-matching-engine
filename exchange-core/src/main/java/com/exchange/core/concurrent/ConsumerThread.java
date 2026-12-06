package com.exchange.core.concurrent;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * A dedicated platform thread that drains one ring buffer forever. Critical-path consumers (the engine)
 * get their own thread so the OS scheduler, not a shared pool, decides when they run, and nothing else
 * can queue in front of them.
 */
public final class ConsumerThread<T> implements AutoCloseable {
    private final RingBuffer<T> ring;
    private final EventHandler<T> handler;
    private final WaitStrategy waitStrategy;
    private final int batchLimit;
    private final Thread thread;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final Consumer<Throwable> onError;
    private final Runnable onIdle;
    private volatile boolean running = true;

    public ConsumerThread(String name, RingBuffer<T> ring, EventHandler<T> handler, WaitStrategy waitStrategy,
                          int batchLimit, Runnable onIdle, Consumer<Throwable> onError) {
        this.ring = ring;
        this.handler = handler;
        this.waitStrategy = waitStrategy;
        this.batchLimit = batchLimit;
        this.onIdle = onIdle;
        this.onError = onError;
        this.thread = new Thread(this::run, name);
        this.thread.setDaemon(true);
    }

    public ConsumerThread<T> start() {
        thread.start();
        return this;
    }

    private void run() {
        int idle = 0;
        try {
            while (running) {
                int n = ring.drain(handler, batchLimit);
                if (n > 0) {
                    idle = 0;
                } else {
                    if (onIdle != null) onIdle.run();
                    idle = waitStrategy.idle(idle);
                }
            }
            // drain what is left so a clean shutdown loses nothing
            while (ring.drain(handler, batchLimit) > 0) {
                // keep draining
            }
        } catch (Throwable t) {
            running = false;
            onError.accept(t);
        } finally {
            stopped.countDown();
        }
    }

    public boolean isRunning() {
        return running;
    }

    public Thread thread() {
        return thread;
    }

    @Override
    public void close() {
        running = false;
        try {
            if (!stopped.await(10, TimeUnit.SECONDS)) {
                thread.interrupt();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
