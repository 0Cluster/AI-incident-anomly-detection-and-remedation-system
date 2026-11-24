package com.platform.ingestion;

import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.lifecycle.IngestionState;
import com.platform.ingestion.ratelimit.NoopRateLimiter;
import com.platform.ingestion.support.RecordingProcessor;
import com.platform.ingestion.support.SlowProcessor;
import com.platform.ingestion.support.TestEvents;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IngestionRuntimeTest {

    private IngestionRuntime runtime;

    @AfterEach
    void cleanup() {
        if (runtime != null) {
            runtime.shutdown();
        }
    }

    @Test
    void bindsLoopbackByDefault() {
        runtime = new IngestionRuntime(config(10, 1, 1_000), new RecordingProcessor(1));
        runtime.start();

        assertThat(runtime.address().getAddress().isLoopbackAddress()).isTrue();
    }

    @Test
    void normalShutdownDrainsQueueAndClosesListener() throws Exception {
        RecordingProcessor processor = new RecordingProcessor(20);
        runtime = new IngestionRuntime(config(100, 2, 5_000), processor);
        runtime.start();
        int port = runtime.port();

        for (int i = 0; i < 20; i++) {
            assertThat(runtime.queue().offer(TestEvents.event("evt-" + i))).isTrue();
        }

        runtime.shutdown();

        assertThat(runtime.lifecycle().state()).isEqualTo(IngestionState.TERMINATED);
        assertThat(runtime.queue().size()).isZero();
        assertThat(runtime.queue().snapshot().processedCount()).isEqualTo(20);
        assertThat(runtime.queue().snapshot().failedCount()).isZero();
        assertThat(processor.count()).isEqualTo(20);
        assertThat(runtime.workerPool().isTerminated()).isTrue();
        runtime.await();

        assertThatThrownBy(() -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 300);
            }
        }).isInstanceOf(IOException.class);

        runtime.shutdown();
    }

    @Test
    void forcedShutdownMarksStateAndLeavesRemainingEventsVisible() throws Exception {
        SlowProcessor processor = new SlowProcessor();
        runtime = new IngestionRuntime(config(10, 1, 100), processor);
        runtime.start();

        assertThat(runtime.queue().offer(TestEvents.event("evt-in-flight"))).isTrue();
        assertThat(processor.awaitStarted(2_000)).isTrue();
        for (int i = 0; i < 4; i++) {
            assertThat(runtime.queue().offer(TestEvents.event("evt-queued-" + i))).isTrue();
        }

        long shutdownStartNanos = System.nanoTime();
        runtime.shutdown();
        long shutdownMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - shutdownStartNanos);

        assertThat(shutdownMillis).isLessThan(3_000L);
        assertThat(runtime.lifecycle().state()).isEqualTo(IngestionState.FORCED_STOP);
        assertThat(runtime.queue().size()).isGreaterThanOrEqualTo(1);
        assertThat(runtime.queue().snapshot().failedCount()).isGreaterThanOrEqualTo(1);
        assertThat(runtime.workerPool().isTerminated()).isTrue();
    }

    @Test
    void shutdownClosesOwnedDependenciesAfterWorkersStop() {
        AtomicBoolean closed = new AtomicBoolean(false);
        runtime = new IngestionRuntime(
                config(10, 1, 1_000),
                new RecordingProcessor(1),
                NoopRateLimiter.INSTANCE,
                () -> closed.set(true));
        runtime.start();

        runtime.shutdown();

        assertThat(closed).isTrue();
    }

    private static IngestionConfig config(int queueCapacity, int workers, long drainTimeoutMs) {
        return new IngestionConfig(
                0,
                16,
                queueCapacity,
                workers,
                64 * 1024,
                32 * 1024,
                32,
                20,
                0,
                0,
                drainTimeoutMs,
                false);
    }
}
