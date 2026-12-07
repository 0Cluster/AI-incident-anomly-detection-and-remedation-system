package com.platform.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.api.HttpApi;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.consumer.ConsumerMetricsSnapshot;
import com.platform.ingestion.incident.IncidentApi;
import com.platform.ingestion.incident.IncidentService;
import com.platform.ingestion.incident.IncidentStore;
import com.platform.ingestion.incident.InMemoryIncidentStore;
import com.platform.ingestion.lifecycle.IngestionLifecycle;
import com.platform.ingestion.metrics.MetricsCollector;
import com.platform.ingestion.persistence.IncidentCircuitBreakerSnapshot;
import com.platform.ingestion.queue.BoundedEventQueue;
import com.platform.ingestion.ratelimit.NoopRateLimiter;
import com.platform.ingestion.ratelimit.RateLimiter;
import com.platform.ingestion.service.DurableEventStore;
import com.platform.ingestion.service.EventAdmissionService;
import com.platform.ingestion.service.EventValidator;
import com.platform.ingestion.worker.EventProcessor;
import com.platform.ingestion.worker.EventWorkerPool;
import com.platform.ingestion.worker.LoggingEventProcessor;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Wires the HTTP server, lifecycle, queue and workers, and owns the single
 * shutdown sequence.
 *
 * <p>Shutdown order:</p>
 * <ol>
 *   <li>transition RUNNING -> STOPPING (admission closes atomically);</li>
 *   <li>stop the HTTP listener (bounded grace period for in-flight responses);</li>
 *   <li>stop the virtual-thread HTTP executor;</li>
 *   <li>let workers drain the queue for the configured deadline;</li>
 *   <li>publish TERMINATED or FORCED_STOP and release the main latch.</li>
 * </ol>
 *
 * <p>The default bounds are 10 seconds HTTP grace, 2 seconds of HTTP-executor
 * cleanup, 8 seconds of worker drain, and up to 2 seconds of forced worker
 * cleanup after the deadline. The absolute default worst case is therefore
 * about 22 seconds. There is deliberately no unbounded wait anywhere.</p>
 */
public final class IngestionRuntime {

    private static final Logger LOG = LoggerFactory.getLogger(IngestionRuntime.class);

    private final IngestionConfig config;
    private final IngestionLifecycle lifecycle;
    private final BoundedEventQueue queue;
    private final MetricsCollector metrics;
    private final EventWorkerPool workerPool;
    private final HttpApi httpApi;
    private final IncidentApi incidentApi;
    private final AutoCloseable ownedResources;
    private final Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker;
    private final Supplier<ConsumerMetricsSnapshot> consumerMetrics;
    private final CountDownLatch shutdownComplete = new CountDownLatch(1);

    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean shutdownStarted = new AtomicBoolean(false);

    private volatile HttpServer server;
    private volatile ExecutorService httpExecutor;
    private volatile Thread shutdownHook;

    public IngestionRuntime(IngestionConfig config) {
        this(config, new LoggingEventProcessor(Duration.ofMillis(config.processingDelayMs())));
    }

    public IngestionRuntime(IngestionConfig config, EventProcessor processor) {
        this(config, processor, NoopRateLimiter.INSTANCE, null, null);
    }

    public IngestionRuntime(
            IngestionConfig config,
            EventProcessor processor,
            RateLimiter rateLimiter,
            AutoCloseable ownedResources) {
        this(config, processor, rateLimiter, ownedResources, null);
    }

    /**
     * Full Day 3/Day 4 wiring. {@code ownedResources}, when present, is closed
     * only after the HTTP listener/executor are stopped and workers have
     * drained. The optional supplier exposes the incident write breaker state
     * through {@code /healthz}.
     */
    public IngestionRuntime(
            IngestionConfig config,
            EventProcessor processor,
            RateLimiter rateLimiter,
            AutoCloseable ownedResources,
            Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker) {
        this(config, processor, rateLimiter, ownedResources, incidentCircuitBreaker, null);
    }

    /**
     * Full Day 3/Day 4/Day 6 wiring. The optional consumer supplier exposes
     * cached process-local consumer metrics through {@code /healthz}; it never
     * calls a KafkaConsumer API from the HTTP thread.
     */
    public IngestionRuntime(
            IngestionConfig config,
            EventProcessor processor,
            RateLimiter rateLimiter,
            AutoCloseable ownedResources,
            Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker,
            Supplier<ConsumerMetricsSnapshot> consumerMetrics) {
        this(config, processor, rateLimiter, ownedResources, incidentCircuitBreaker,
                consumerMetrics, new InMemoryIncidentStore());
    }

    /** Full wiring with an explicit durable or in-memory incident store. */
    public IngestionRuntime(
            IngestionConfig config,
            EventProcessor processor,
            RateLimiter rateLimiter,
            AutoCloseable ownedResources,
            Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker,
            Supplier<ConsumerMetricsSnapshot> consumerMetrics,
            IncidentStore incidentStore) {
        this(config, processor, rateLimiter, ownedResources, incidentCircuitBreaker,
                consumerMetrics, incidentStore, DurableEventStore.none());
    }

    /**
     * Full wiring including durable admission. When {@code durableStore} is not
     * {@link DurableEventStore#none()}, a 202 response means the event was
     * persisted before acknowledgement.
     */
    public IngestionRuntime(
            IngestionConfig config,
            EventProcessor processor,
            RateLimiter rateLimiter,
            AutoCloseable ownedResources,
            Supplier<IncidentCircuitBreakerSnapshot> incidentCircuitBreaker,
            Supplier<ConsumerMetricsSnapshot> consumerMetrics,
            IncidentStore incidentStore,
            DurableEventStore durableStore) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(processor, "processor must not be null");
        this.ownedResources = ownedResources;
        this.incidentCircuitBreaker = incidentCircuitBreaker;
        this.consumerMetrics = consumerMetrics;

        ObjectMapper mapper = JsonSupport.createObjectMapper();
        this.lifecycle = new IngestionLifecycle();
        this.queue = new BoundedEventQueue(config.queueCapacity());
        this.metrics = new MetricsCollector();
        EventValidator validator = new EventValidator(
                mapper, config.maxPayloadBytes(), config.maxPayloadDepth());
        EventAdmissionService admission = new EventAdmissionService(
                lifecycle, queue, Objects.requireNonNull(durableStore, "durableStore must not be null"));
        this.workerPool = new EventWorkerPool(
                queue, processor, config.workerCount(), config.pollTimeoutMs(), lifecycle);
        this.httpApi = new HttpApi(mapper, lifecycle, queue, validator, admission,
                Objects.requireNonNull(rateLimiter, "rateLimiter must not be null"),
                config, metrics, incidentCircuitBreaker, consumerMetrics);
        this.incidentApi = new IncidentApi(mapper, new IncidentService(
                Objects.requireNonNull(incidentStore, "incidentStore")));
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("ingestion runtime already started");
        }
        try {
            workerPool.start();

            HttpServer newServer = HttpServer.create(
                    new InetSocketAddress(config.bindAddress(), config.port()), config.backlog());
            ExecutorService newHttpExecutor = Executors.newVirtualThreadPerTaskExecutor();

            // Publish the resources before start() so the failure path can
            // still stop a partially started server/executor.
            this.server = newServer;
            this.httpExecutor = newHttpExecutor;

            newServer.setExecutor(newHttpExecutor);
            newServer.createContext("/", httpApi::handle);
            newServer.createContext("/api/v1/incidents", incidentApi::handle);
            newServer.start();

            Thread hook = new Thread(this::shutdown, "ingestion-shutdown-hook");
            Runtime.getRuntime().addShutdownHook(hook);
            this.shutdownHook = hook;

            LOG.info("ingestion service started: bindAddress={} port={} workers={} queueCapacity={} "
                            + "maxBodyBytes={} maxPayloadBytes={} maxPayloadDepth={} "
                            + "httpVirtualThreads=true",
                    config.bindAddress(), port(), config.workerCount(), config.queueCapacity(),
                    config.maxBodyBytes(), config.maxPayloadBytes(), config.maxPayloadDepth());
        } catch (Exception ex) {
            LOG.error("ingestion service failed to start", ex);
            shutdown();
            throw new IllegalStateException("Could not start ingestion service", ex);
        }
    }

    public int port() {
        HttpServer current = server;
        return current == null ? config.port() : current.getAddress().getPort();
    }

    /**
     * Actual bound address after {@link #start()}; useful for ephemeral-port
     * tests and for confirming that the default bind is loopback.
     */
    public InetSocketAddress address() {
        HttpServer current = server;
        if (current == null) {
            throw new IllegalStateException("ingestion runtime has not started");
        }
        return current.getAddress();
    }

    public void await() throws InterruptedException {
        shutdownComplete.await();
    }

    /**
     * Idempotent. The first caller runs the sequence; later callers return
     * immediately because the first caller already completed (or is running)
     * the bounded shutdown.
     */
    public void shutdown() {
        if (!shutdownStarted.compareAndSet(false, true)) {
            return;
        }

        LOG.info("shutdown started: state={} queueSize={} accepted={} processed={} failed={}",
                lifecycle.state(), queue.size(), queue.snapshot().acceptedCount(),
                queue.snapshot().processedCount(), queue.snapshot().failedCount());

        try {
            lifecycle.beginShutdown();

            HttpServer currentServer = server;
            if (currentServer != null) {
                try {
                    currentServer.stop(config.httpGraceSeconds());
                    LOG.info("HTTP server stopped: graceSeconds={}", config.httpGraceSeconds());
                } catch (RuntimeException ex) {
                    LOG.warn("HTTP server stop failed", ex);
                }
            }

            ExecutorService currentExecutor = httpExecutor;
            if (currentExecutor != null) {
                currentExecutor.shutdown();
                try {
                    if (!currentExecutor.awaitTermination(2, TimeUnit.SECONDS)) {
                        currentExecutor.shutdownNow();
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    currentExecutor.shutdownNow();
                }
            }

            EventWorkerPool.DrainResult result =
                    workerPool.drain(Duration.ofMillis(config.drainTimeoutMs()));
            boolean forced = !result.drained() || result.remaining() > 0;
            lifecycle.markTerminated(forced);

            if (forced) {
                LOG.warn("shutdown forced: remainingEvents={} processed={} failed={}",
                        result.remaining(), result.snapshot().processedCount(),
                        result.snapshot().failedCount());
            } else {
                LOG.info("shutdown drained: remainingEvents=0 processed={} failed={}",
                        result.snapshot().processedCount(), result.snapshot().failedCount());
            }
            LOG.info("shutdown complete: state={}", lifecycle.state());
        } catch (RuntimeException ex) {
            LOG.error("unexpected shutdown failure; publishing FORCED_STOP", ex);
            lifecycle.markTerminated(true);
        } finally {
            removeShutdownHook();
            closeOwnedResources();
            shutdownComplete.countDown();
        }
    }

    private void closeOwnedResources() {
        if (ownedResources == null) {
            return;
        }
        try {
            ownedResources.close();
        } catch (Exception ex) {
            LOG.warn("owned Day 3 resources failed to close: {}", ex.toString());
        }
    }

    private void removeShutdownHook() {
        Thread hook = shutdownHook;
        if (hook == null || Thread.currentThread() == hook) {
            return;
        }
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
            shutdownHook = null;
        } catch (IllegalStateException | IllegalArgumentException ex) {
            // JVM shutdown is already in progress, or the hook was never
            // registered because startup failed. Nothing else to do.
            LOG.debug("could not remove shutdown hook: {}", ex.getMessage());
        }
    }

    public IngestionLifecycle lifecycle() {
        return lifecycle;
    }

    public BoundedEventQueue queue() {
        return queue;
    }

    public MetricsCollector metrics() {
        return metrics;
    }

    public EventWorkerPool workerPool() {
        return workerPool;
    }
}
