package com.platform.operations.trace;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded in-process span queue with a single daemon exporter.
 *
 * <p>When the queue is full spans are dropped and counted; request handling is
 * never blocked by telemetry. Exporter failures are isolated. Close flushes the
 * remaining queue once and stops the worker.</p>
 */
public final class Tracing implements AutoCloseable {
    public static final int DEFAULT_MAX_QUEUE = 256;
    public static final int DEFAULT_BATCH = 32;
    public static final long DEFAULT_FLUSH_MS = 200;

    private final TraceExporter exporter;
    private final BlockingQueue<SpanData> queue;
    private final int batchSize;
    private final long flushMs;
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong exported = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final Thread worker;
    private volatile boolean running = true;

    public Tracing(TraceExporter exporter) {
        this(exporter, DEFAULT_MAX_QUEUE, DEFAULT_BATCH, DEFAULT_FLUSH_MS, true);
    }

    Tracing(
            TraceExporter exporter,
            int maxQueue,
            int batchSize,
            long flushMs,
            boolean startWorker) {
        this.exporter = exporter;
        this.queue = new ArrayBlockingQueue<>(Math.max(1, maxQueue));
        this.batchSize = Math.max(1, batchSize);
        this.flushMs = Math.max(1, flushMs);
        this.worker = startWorker ? new Thread(this::run, "trace-exporter") : null;
        if (worker != null) {
            worker.setDaemon(true);
            worker.start();
        }
    }

    /** Start a server span from an optional inbound context. */
    public Span start(TraceContext parent, String name, Map<String, String> attributes) {
        TraceContext context = parent == null ? TraceContext.newTrace() : parent.child();
        return new Span(context, parent == null ? "" : parent.spanId(), name, attributes);
    }

    boolean enqueue(SpanData span) {
        if (queue.offer(span)) {
            return true;
        }
        dropped.incrementAndGet();
        return false;
    }

    public long dropped() {
        return dropped.get();
    }

    public long exported() {
        return exported.get();
    }

    public long failed() {
        return failed.get();
    }

    public int queueSize() {
        return queue.size();
    }

    private void run() {
        List<SpanData> batch = new ArrayList<>(batchSize);
        while (running || !queue.isEmpty()) {
            try {
                SpanData first = queue.poll(flushMs, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                batch.add(first);
                queue.drainTo(batch, batchSize - 1);
                try {
                    exporter.export(List.copyOf(batch));
                    exported.addAndGet(batch.size());
                } catch (RuntimeException error) {
                    failed.addAndGet(batch.size());
                }
                batch.clear();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @Override
    public void close() {
        running = false;
        if (worker != null) {
            try {
                worker.join(2_000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        try {
            exporter.close();
        } catch (Exception ignored) {
            // Shutdown is best effort.
        }
    }

    /** One in-flight server span. */
    public final class Span {
        private final TraceContext context;
        private final String parentSpanId;
        private final String name;
        private final Map<String, String> attributes;
        private final long startNanos = System.nanoTime();
        private final long startEpochNanos = System.currentTimeMillis() * 1_000_000L;
        private boolean finished;

        private Span(
                TraceContext context,
                String parentSpanId,
                String name,
                Map<String, String> attributes) {
            this.context = context;
            this.parentSpanId = parentSpanId;
            this.name = name;
            this.attributes = new LinkedHashMap<>(attributes);
        }

        public TraceContext context() {
            return context;
        }

        public void attribute(String key, String value) {
            if (!finished && key != null && key.length() <= 128 && value != null) {
                attributes.put(key, value);
            }
        }

        /** Finish once; later calls are ignored. */
        public void finish(int httpStatus) {
            if (finished) {
                return;
            }
            long endNanos = System.nanoTime();
            attributes.put("http.status_code", Integer.toString(httpStatus));
            finished = true;
            enqueue(new SpanData(
                    context.traceId(),
                    context.spanId(),
                    parentSpanId,
                    name,
                    startEpochNanos,
                    startEpochNanos + Math.max(0, endNanos - startNanos),
                    httpStatus >= 500 ? "error" : "ok",
                    attributes));
        }
    }
}
