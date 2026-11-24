package com.platform.ingestion.config;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Day3ConfigTest {

    @Test
    void defaultsAreExplicitWhenRequiredCredentialsArePresent() {
        Day3Config config = Day3Config.fromEnvironment(Map.of(
                "INGESTION_DB_PASSWORD", "local-db-password"));

        assertThat(config.persistenceEnabled()).isTrue();
        assertThat(config.jdbcUrl()).isEqualTo(Day3Config.DEFAULT_JDBC_URL);
        assertThat(config.jdbcUser()).isEqualTo("incident");
        assertThat(config.dbPoolSize()).isEqualTo(4);
        assertThat(config.dbConnectionTimeoutMs()).isEqualTo(2_000);
        assertThat(config.persistenceMaxAttempts()).isEqualTo(3);
        assertThat(config.rateLimitEnabled()).isTrue();
        assertThat(config.redisHost()).isEqualTo("127.0.0.1");
        assertThat(config.redisPort()).isEqualTo(6379);
        assertThat(config.redisDatabase()).isZero();
        assertThat(config.redisTimeoutMs()).isEqualTo(250);
        assertThat(config.rateLimitWindowMs()).isEqualTo(1_000);
        assertThat(config.rateLimitQuota()).isEqualTo(100);
        assertThat(config.rateLimitFailOpen()).isFalse();
    }

    @Test
    void persistencePasswordIsRequiredWhenPersistenceIsEnabled() {
        assertThatThrownBy(() -> Day3Config.fromEnvironment(Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("jdbcPassword");
    }

    @Test
    void aDisabledIncrementNeedsNoDependencyCredentials() {
        Day3Config config = Day3Config.fromEnvironment(Map.of(
                "INGESTION_PERSISTENCE_ENABLED", "false",
                "INGESTION_RATE_LIMIT_ENABLED", "false"));

        assertThat(config.persistenceEnabled()).isFalse();
        assertThat(config.rateLimitEnabled()).isFalse();
    }

    @Test
    void rejectsUnsafePoolTimeoutAndQuotaValues() {
        assertThatThrownBy(() -> Day3Config.fromEnvironment(Map.of(
                "INGESTION_DB_PASSWORD", "password",
                "INGESTION_DB_POOL_SIZE", "51")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dbPoolSize");

        assertThatThrownBy(() -> Day3Config.fromEnvironment(Map.of(
                "INGESTION_DB_PASSWORD", "password",
                "INGESTION_DB_CONNECTION_TIMEOUT_MS", "100")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dbConnectionTimeoutMs");

        assertThatThrownBy(() -> Day3Config.fromEnvironment(Map.of(
                "INGESTION_DB_PASSWORD", "password",
                "INGESTION_RATE_LIMIT_QUOTA", "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rateLimitQuota");
    }
}
