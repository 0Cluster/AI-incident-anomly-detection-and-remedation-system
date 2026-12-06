package com.platform.detection.source;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.detection.json.DetectionJson;
import com.platform.detection.service.ServiceMetric;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;
import java.util.Map;

/**
 * Bounded JSON deserializer for the service-metrics topic.
 *
 * <p>The message is a single flat sample. Unknown metric names, oversized
 * payloads, and missing fields are dropped rather than poisoning the job.
 * Identity is never derived from the topic; it is carried per sample.</p>
 */
public final class ServiceMetricDeserializationSchema
        implements KafkaRecordDeserializationSchema<ServiceMetric> {
    private static final long serialVersionUID = 1L;

    private static final Map<String, String> METRIC_ALIASES = Map.of(
            "cpu_percent", "cpu.percent",
            "rss_kib", "memory.rss_kib",
            "fd_count", "fds",
            "vsz_kib", "memory.vsz_kib",
            "io_read_bytes", "io.read_bytes",
            "io_write_bytes", "io.write_bytes");

    private final int maxBytes;
    private transient ObjectMapper mapper;

    public ServiceMetricDeserializationSchema(int maxBytes) {
        if (maxBytes < 1_024 || maxBytes > 4 * 1024 * 1024) {
            throw new IllegalArgumentException("maxBytes must be 1 KiB-4 MiB");
        }
        this.maxBytes = maxBytes;
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<ServiceMetric> out)
            throws IOException {
        byte[] value = record.value();
        if (value == null || value.length == 0 || value.length > maxBytes) {
            return;
        }
        ObjectMapper objectMapper = mapper();
        JsonNode node;
        try {
            node = objectMapper.readTree(value);
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            return;
        }
        if (node == null || !node.isObject()) {
            return;
        }
        String metricName = text(node, "metric_name");
        if (metricName == null) {
            return;
        }
        metricName = METRIC_ALIASES.getOrDefault(metricName, metricName);
        if (node.has("value")) {
            // Bounded pass-through; ServiceMetric validates finiteness.
            double valueNumber = node.get("value").asDouble(Double.NaN);
            if (Double.isFinite(valueNumber)) {
                // Observed time is required; no clock is invented in the parser.
                try {
                    out.collect(new ServiceMetric(
                            text(node, "tenant_id"),
                            text(node, "host_id"),
                            text(node, "service_id"),
                            text(node, "instance_id"),
                            metricName,
                            valueNumber,
                            node.path("observed_at_unix_ms").asLong(0L)));
                } catch (IllegalArgumentException ignored) {
                    // Invalid sample: drop it. The DLQ handles malformed events,
                    // but a single bad metric must not stop the stream.
                }
            }
        }
    }

    private ObjectMapper mapper() {
        if (mapper == null) {
            mapper = DetectionJson.mapper();
        }
        return mapper;
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || !value.isTextual() ? null : value.asText();
    }

    @Override
    public TypeInformation<ServiceMetric> getProducedType() {
        return TypeInformation.of(ServiceMetric.class);
    }
}
