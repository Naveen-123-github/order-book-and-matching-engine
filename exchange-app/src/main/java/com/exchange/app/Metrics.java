package com.exchange.app;

import com.exchange.core.concurrent.EventHandler;
import com.exchange.core.engine.EngineEvent;
import io.prometheus.client.Collector;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.GaugeMetricFamily;
import io.prometheus.client.Histogram;
import io.prometheus.client.hotspot.DefaultExports;

import java.util.ArrayList;
import java.util.List;
import java.util.function.DoubleSupplier;

/**
 * Prometheus metrics. Most values are read at scrape time from the components (no bookkeeping on the hot path).
 * The one histogram, command latency (ingress -> dispatch), is observed on the dispatcher thread, never the engine
 * thread.
 */
public final class Metrics implements EventHandler<EngineEvent> {
    final CollectorRegistry registry = new CollectorRegistry();
    private final Histogram commandLatency = Histogram.build()
            .name("exchange_command_latency_seconds")
            .help("Time from a command entering the system to its first output event being dispatched")
            .buckets(1e-6, 2e-6, 5e-6, 10e-6, 20e-6, 50e-6, 100e-6, 200e-6, 500e-6, 1e-3, 2e-3, 5e-3, 10e-3, 50e-3, 0.1, 0.5, 1)
            .register(registry);
    private final List<Gauge> gauges = new ArrayList<>();
    private long lastSequence = -1;

    private record Gauge(String name, String help, DoubleSupplier value) {
    }

    public Metrics() {
        DefaultExports.register(registry); // JVM: GC pauses, heap, threads, ...
        registry.register(new Collector() {
            @Override
            public List<MetricFamilySamples> collect() {
                List<MetricFamilySamples> out = new ArrayList<>();
                for (Gauge g : gauges) {
                    double v;
                    try {
                        v = g.value().getAsDouble();
                    } catch (RuntimeException e) {
                        v = Double.NaN; // e.g. database down: report NaN rather than failing the scrape
                    }
                    out.add(new GaugeMetricFamily(g.name(), g.help(), v));
                }
                return out;
            }
        });
    }

    public Metrics gauge(String name, String help, DoubleSupplier value) {
        gauges.add(new Gauge(name, help, value));
        return this;
    }

    @Override
    public void onEvent(EngineEvent e, long seq, boolean endOfBatch) {
        if (e.sequence != lastSequence) { // first event of each command
            lastSequence = e.sequence;
            if (e.ingressNanos > 0) commandLatency.observe((System.nanoTime() - e.ingressNanos) / 1e9);
        }
    }
}
