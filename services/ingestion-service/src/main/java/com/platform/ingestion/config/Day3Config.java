package com.platform.ingestion.config;

import java.util.Map;

/**
 * Configuration for the Day 3 infrastructure. It is separate from
 * {@link IngestionConfig} so the Day 2 HTTP/queue contract can remain unchanged
 * and tests can opt into persistence or limiting independently.
 */
public record Day3Config(
        boolean persistenceEnabled,
        String jdbcUrl,
        String jdbcUser,
        String jdbcPassword,
        int dbPoolSize,
        long dbConnectionTimeoutMs,
        int persistenceMaxAttempts,
        boolean rateLimitEnabled,
        String redisHost,
        int redisPort,
        String redisPassword,
        int redisDatabase,
        long redisTimeoutMs,
        long rateLimitWindowMs,
        int rateLimitQuota,
        boolean rateLimitFailOpen) {

    public static final boolean DEFAULT_PERSISTENCE_ENABLED = true;
    public static final String DEFAULT_JDBC_URL =
            "jdbc:mysql://127.0.0.1:3306/incidents"
                    + "?sslMode=DISABLED&allowPublicKeyRetrieval=true"
                    + "&connectionTimeZone=UTC&characterEncoding=utf8";
    public static final String DEFAULT_JDBC_USER = "incident";
    public static final int DEFAULT_DB_POOL_SIZE = 4;
    public static final long DEFAULT_DB_CONNECTION_TIMEOUT_MS = 2_000;
    public static final int DEFAULT_PERSISTENCE_MAX_ATTEMPTS = 3;

    public static final boolean DEFAULT_RATE_LIMIT_ENABLED = true;
    public static final String DEFAULT_REDIS_HOST = "127.0.0.1";
    public static final int DEFAULT_REDIS_PORT = 6379;
    public static final int DEFAULT_REDIS_DATABASE = 0;
    public static final long DEFAULT_REDIS_TIMEOUT_MS = 250;
    public static final long DEFAULT_RATE_LIMIT_WINDOW_MS = 1_000;
    public static final int DEFAULT_RATE_LIMIT_QUOTA = 100;
    public static final boolean DEFAULT_RATE_LIMIT_FAIL_OPEN = false;

    public Day3Config {
        StringBuilder errors = new StringBuilder();
        if (persistenceEnabled) {
            if (jdbcUrl == null || jdbcUrl.isBlank()) {
                errors.append("jdbcUrl must not be blank when persistence is enabled; ");
            }
            if (jdbcUser == null || jdbcUser.isBlank()) {
                errors.append("jdbcUser must not be blank when persistence is enabled; ");
            }
            if (jdbcPassword == null || jdbcPassword.isBlank()) {
                errors.append("jdbcPassword must not be blank when persistence is enabled; ");
            }
        }
        if (dbPoolSize <= 0 || dbPoolSize > 50) {
            errors.append("dbPoolSize must be between 1 and 50; ");
        }
        if (dbConnectionTimeoutMs < 250 || dbConnectionTimeoutMs > 30_000) {
            errors.append("dbConnectionTimeoutMs must be between 250 and 30000; ");
        }
        if (persistenceMaxAttempts <= 0 || persistenceMaxAttempts > 10) {
            errors.append("persistenceMaxAttempts must be between 1 and 10; ");
        }
        if (rateLimitEnabled) {
            if (redisHost == null || redisHost.isBlank()) {
                errors.append("redisHost must not be blank when rate limiting is enabled; ");
            }
            if (redisPort <= 0 || redisPort > 65_535) {
                errors.append("redisPort must be between 1 and 65535; ");
            }
            if (redisDatabase < 0 || redisDatabase > 15) {
                errors.append("redisDatabase must be between 0 and 15; ");
            }
            if (redisTimeoutMs < 10 || redisTimeoutMs > 30_000) {
                errors.append("redisTimeoutMs must be between 10 and 30000; ");
            }
            if (rateLimitWindowMs <= 0) {
                errors.append("rateLimitWindowMs must be > 0; ");
            }
            if (rateLimitQuota <= 0) {
                errors.append("rateLimitQuota must be > 0; ");
            }
        }
        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid Day 3 configuration: " + errors);
        }
    }

    public static Day3Config fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    public static Day3Config fromEnvironment(Map<String, String> environment) {
        return new Day3Config(
                booleanValue(environment, "INGESTION_PERSISTENCE_ENABLED",
                        DEFAULT_PERSISTENCE_ENABLED),
                stringValue(environment, "INGESTION_DB_URL", DEFAULT_JDBC_URL),
                stringValue(environment, "INGESTION_DB_USER", DEFAULT_JDBC_USER),
                stringValue(environment, "INGESTION_DB_PASSWORD", ""),
                intValue(environment, "INGESTION_DB_POOL_SIZE", DEFAULT_DB_POOL_SIZE),
                longValue(environment, "INGESTION_DB_CONNECTION_TIMEOUT_MS",
                        DEFAULT_DB_CONNECTION_TIMEOUT_MS),
                intValue(environment, "INGESTION_PERSISTENCE_MAX_ATTEMPTS",
                        DEFAULT_PERSISTENCE_MAX_ATTEMPTS),
                booleanValue(environment, "INGESTION_RATE_LIMIT_ENABLED",
                        DEFAULT_RATE_LIMIT_ENABLED),
                stringValue(environment, "INGESTION_REDIS_HOST", DEFAULT_REDIS_HOST),
                intValue(environment, "INGESTION_REDIS_PORT", DEFAULT_REDIS_PORT),
                stringValue(environment, "INGESTION_REDIS_PASSWORD", ""),
                intValue(environment, "INGESTION_REDIS_DATABASE", DEFAULT_REDIS_DATABASE),
                longValue(environment, "INGESTION_REDIS_TIMEOUT_MS", DEFAULT_REDIS_TIMEOUT_MS),
                longValue(environment, "INGESTION_RATE_LIMIT_WINDOW_MS",
                        DEFAULT_RATE_LIMIT_WINDOW_MS),
                intValue(environment, "INGESTION_RATE_LIMIT_QUOTA", DEFAULT_RATE_LIMIT_QUOTA),
                booleanValue(environment, "INGESTION_RATE_LIMIT_FAIL_OPEN",
                        DEFAULT_RATE_LIMIT_FAIL_OPEN));
    }

    private static String stringValue(Map<String, String> environment, String name, String defaultValue) {
        String raw = environment.get(name);
        return raw == null || raw.isBlank() ? defaultValue : raw.trim();
    }

    private static int intValue(Map<String, String> environment, String name, int defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(name + " must be an integer, got: " + raw, ex);
        }
    }

    private static long longValue(Map<String, String> environment, String name, long defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException(name + " must be a long, got: " + raw, ex);
        }
    }

    private static boolean booleanValue(Map<String, String> environment, String name, boolean defaultValue) {
        String raw = environment.get(name);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        if ("true".equalsIgnoreCase(raw.trim())) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw.trim())) {
            return false;
        }
        throw new IllegalArgumentException(name + " must be true or false, got: " + raw);
    }
}
