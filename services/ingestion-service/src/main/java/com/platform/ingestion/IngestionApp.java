package com.platform.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.ingestion.config.Day3Config;
import com.platform.ingestion.config.IngestionConfig;
import com.platform.ingestion.config.JsonSupport;
import com.platform.ingestion.config.KafkaConfig;
import com.platform.ingestion.config.KafkaConsumerConfig;
import com.platform.ingestion.anomaly.AnomalyConsumer;
import com.platform.ingestion.anomaly.AnomalyIncidentConfig;
import com.platform.ingestion.anomaly.AnomalyIncidentProcessor;
import com.platform.ingestion.anomaly.KafkaLifecyclePublisher;
import com.platform.ingestion.incident.InMemoryIncidentStore;
import com.platform.ingestion.incident.JdbcIncidentStore;
import com.platform.ingestion.worker.LoggingEventProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Executable entry point. The main thread blocks on a latch; the JVM shutdown
 * hook owns the bounded shutdown sequence. SIGTERM/SIGINT therefore trigger
 * the same code path as a programmatic shutdown.
 */
public final class IngestionApp {

    private static final Logger LOG = LoggerFactory.getLogger(IngestionApp.class);

    private IngestionApp() {
    }

    public static void main(String[] args) {
        IngestionConfig config;
        Day3Config day3Config;
        KafkaConfig kafkaConfig;
        KafkaConsumerConfig consumerConfig;
        try {
            config = IngestionConfig.fromEnvironment();
            day3Config = Day3Config.fromEnvironment();
            kafkaConfig = KafkaConfig.fromEnvironment();
            consumerConfig = KafkaConsumerConfig.fromEnvironment(kafkaConfig.topic());
        } catch (RuntimeException ex) {
            System.err.println("Invalid ingestion configuration: " + ex.getMessage());
            System.exit(2);
            return;
        }

        ObjectMapper mapper = JsonSupport.createObjectMapper();
        Day3Resources resources;
        try {
            resources = Day3Resources.open(
                    config, day3Config, kafkaConfig, consumerConfig, mapper,
                    new LoggingEventProcessor(Duration.ofMillis(config.processingDelayMs())));
        } catch (RuntimeException ex) {
            LOG.error("could not initialize ingestion dependencies", ex);
            System.exit(1);
            return;
        }

        AnomalyConsumer anomalyConsumer = null;
        KafkaLifecyclePublisher lifecyclePublisher = null;
        if (kafkaConfig.enabled() && resources.database() != null) {
            AnomalyIncidentConfig anomalyConfig =
                    AnomalyIncidentConfig.fromEnvironment(kafkaConfig.bootstrapServers());
            if (anomalyConfig.enabled()) {
                lifecyclePublisher = new KafkaLifecyclePublisher(
                        anomalyConfig.bootstrapServers(),
                        anomalyConfig.updatesTopic(),
                        mapper,
                        5_000);
                AnomalyIncidentProcessor anomalyProcessor = new AnomalyIncidentProcessor(
                        resources.database().incidentWriter(), lifecyclePublisher);
                anomalyConsumer = new AnomalyConsumer(anomalyConfig, anomalyProcessor, mapper);
                anomalyConsumer.start();
                LOG.info("anomaly incident consumer started: topic={} group={}",
                        anomalyConfig.anomalyTopic(), anomalyConfig.groupId());
            }
        }

        IngestionRuntime runtime = new IngestionRuntime(
                config, resources.eventProcessor(), resources.rateLimiter(), resources,
                resources.incidentCircuitBreakerSnapshotSupplier(),
                resources.consumerMetricsSupplier(),
                resources.database() == null
                        ? new InMemoryIncidentStore()
                        : new JdbcIncidentStore(resources.database().dataSource()),
                resources.durableEventStore());
        try {
            runtime.start();
            runtime.await();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            runtime.shutdown();
        } catch (RuntimeException ex) {
            LOG.error("ingestion service terminated with an error", ex);
            runtime.shutdown();
            System.exit(1);
        } finally {
            if (anomalyConsumer != null) {
                anomalyConsumer.close();
            }
            if (lifecyclePublisher != null) {
                lifecyclePublisher.close();
            }
        }
    }
}
