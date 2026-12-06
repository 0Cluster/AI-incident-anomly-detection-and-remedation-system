package com.platform.operations.trace;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class TracingTest {
    private static final class RecordingExporter implements TraceExporter {
        final CopyOnWriteArrayList<SpanData> spans = new CopyOnWriteArrayList<>();
        volatile boolean fail;

        @Override
        public void export(List<SpanData> batch) {
            if (fail) {
                throw new IllegalStateException("down");
            }
            spans.addAll(batch);
        }
    }

    @Test
    void queueIsBoundedAndDropsAreCounted() {
        RecordingExporter exporter = new RecordingExporter();
        Tracing tracing = new Tracing(exporter, 2, 2, 50, false);
        long start = System.currentTimeMillis() * 1_000_000L;
        SpanData span = new SpanData("a".repeat(32), "b".repeat(16), "", "test", start, start + 1, "ok", Map.of());
        assertThat(tracing.enqueue(span)).isTrue();
        assertThat(tracing.enqueue(span)).isTrue();
        assertThat(tracing.enqueue(span)).isFalse();
        assertThat(tracing.dropped()).isEqualTo(1);
        assertThat(tracing.queueSize()).isEqualTo(2);
    }

    @Test
    void workerExportsFinishedSpansAndIsolatesFailures() throws Exception {
        RecordingExporter exporter = new RecordingExporter();
        Tracing tracing = new Tracing(exporter, 16, 4, 10, true);
        Tracing.Span first = tracing.start(null, "HTTP GET", Map.of("http.method", "GET"));
        first.finish(200);
        first.finish(500); // idempotent: the second finish is ignored
        Tracing.Span second = tracing.start(TraceContext.newTrace(), "HTTP POST", Map.of());
        second.finish(500);

        waitFor(() -> exporter.spans.size() == 2);
        assertThat(exporter.spans).hasSize(2);
        assertThat(exporter.spans.get(0).status()).isEqualTo("ok");
        assertThat(exporter.spans.get(0).attributes()).containsEntry("http.status_code", "200");
        assertThat(exporter.spans.get(1).status()).isEqualTo("error");
        assertThat(exporter.spans.get(1).parentSpanId()).isNotBlank();
        tracing.close();

        RecordingExporter failing = new RecordingExporter();
        failing.fail = true;
        Tracing broken = new Tracing(failing, 16, 4, 10, true);
        broken.start(null, "HTTP GET", Map.of()).finish(200);
        waitFor(() -> broken.failed() == 1);
        assertThat(broken.failed()).isEqualTo(1);
        broken.close();
    }

    @Test
    void closeFlushesRemainingQueue() {
        CountDownLatch exported = new CountDownLatch(1);
        TraceExporter exporter = spans -> exported.countDown();
        Tracing tracing = new Tracing(exporter, 8, 8, 5, true);
        tracing.start(null, "HTTP GET", Map.of()).finish(200);
        tracing.close();
        assertThat(exported.getCount()).isZero();
    }

    private static void waitFor(java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
    }
}
