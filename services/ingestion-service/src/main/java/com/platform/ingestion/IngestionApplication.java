package com.platform.ingestion;

import com.platform.ingestion.config.IngestionConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executable entry point. The main thread blocks on a latch; the JVM shutdown
 * hook owns the bounded shutdown sequence. SIGTERM/SIGINT therefore trigger
 * the same code path as a programmatic shutdown.
 */
public final class IngestionApplication {

    private static final Logger LOG = LoggerFactory.getLogger(IngestionApplication.class);

    private IngestionApplication() {
    }

    public static void main(String[] args) {
        IngestionConfig config;
        try {
            config = IngestionConfig.fromEnvironment();
        } catch (RuntimeException ex) {
            System.err.println("Invalid ingestion configuration: " + ex.getMessage());
            System.exit(2);
            return;
        }

        IngestionRuntime runtime = new IngestionRuntime(config);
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
        }
    }
}
