package com.platform.detection.serialization;

import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.IncidentAlert;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IncidentAlertSerializationTest {

    @Test
    void serializesRequiredContractFields() throws Exception {
        IncidentAlert alert = new IncidentAlert(
                "alert-123",
                "ERROR_RATIO",
                "2026-11-30T12:00:00Z",
                "2026-11-30T12:05:00Z",
                "checkout-api",
                "payment.failed",
                1_000L,
                151L,
                0.151,
                30.2);
        ProducerRecord<byte[], byte[]> record =
                new IncidentAlertSerializationSchema("incidents.v1")
                        .serialize(alert, null, null);

        var node = DetectionJson.mapper().readTree(record.value());
        assertThat(node.get("schemaVersion").asInt()).isEqualTo(1);
        assertThat(node.get("alertId").asText()).isEqualTo("alert-123");
        assertThat(node.get("ruleId").asText()).isEqualTo("ERROR_RATIO");
        assertThat(node.get("windowStart").asText()).isEqualTo("2026-11-30T12:00:00Z");
        assertThat(node.get("windowEnd").asText()).isEqualTo("2026-11-30T12:05:00Z");
        assertThat(node.get("source").asText()).isEqualTo("checkout-api");
        assertThat(node.get("eventType").asText()).isEqualTo("payment.failed");
        assertThat(node.get("totalCount").asLong()).isEqualTo(1_000L);
        assertThat(node.get("errorCount").asLong()).isEqualTo(151L);
        assertThat(node.get("errorRatio").asDouble()).isEqualTo(0.151);
        assertThat(node.get("errorsPerMinute").asDouble()).isEqualTo(30.2);
        assertThat(new String(record.key(), java.nio.charset.StandardCharsets.UTF_8))
                .isEqualTo("checkout-api");
    }
}
