package com.platform.ingestion.persistence;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IncidentResilienceConfigTest {

    @Test
    void productionConfigurationMatchesTheDay4Contract() {
        IncidentResilienceConfig config = IncidentResilienceConfig.production();

        assertThat(config.failureRateThreshold()).isEqualTo(50f);
        assertThat(config.slowCallDurationThreshold()).isEqualTo(Duration.ofMillis(200));
        assertThat(config.slowCallRateThreshold()).isEqualTo(50f);
        assertThat(config.slidingWindowSize()).isEqualTo(10);
        assertThat(config.minimumNumberOfCalls()).isEqualTo(5);
        assertThat(config.waitDurationInOpenState()).isEqualTo(Duration.ofSeconds(5));
        assertThat(config.permittedNumberOfCallsInHalfOpenState()).isEqualTo(3);
    }

    @Test
    void rejectsInvalidThresholdsAndWindowRelationships() {
        assertThatThrownBy(() -> new IncidentResilienceConfig(
                0f, Duration.ofMillis(200), 50f, 10, 5,
                Duration.ofSeconds(5), 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("failureRateThreshold");

        assertThatThrownBy(() -> new IncidentResilienceConfig(
                50f, Duration.ofMillis(200), 50f, 10, 11,
                Duration.ofSeconds(5), 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("minimumNumberOfCalls");

        assertThatThrownBy(() -> new IncidentResilienceConfig(
                50f, Duration.ofMillis(200), 50f, 10, 5,
                Duration.ZERO, 3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("waitDurationInOpenState");
    }
}
