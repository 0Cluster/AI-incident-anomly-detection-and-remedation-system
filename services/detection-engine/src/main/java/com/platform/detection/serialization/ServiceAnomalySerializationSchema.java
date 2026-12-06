package com.platform.detection.serialization;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.detection.json.DetectionJson;
import com.platform.detection.service.ServiceAnomaly;
import org.apache.flink.api.common.serialization.SerializationSchema;

/** Emits one bounded JSON anomaly event per record. */
public final class ServiceAnomalySerializationSchema implements SerializationSchema<ServiceAnomaly> {
    private static final long serialVersionUID = 1L;
    private transient ObjectMapper mapper;

    @Override
    public byte[] serialize(ServiceAnomaly element) {
        try {
            if (mapper == null) {
                mapper = DetectionJson.mapper();
            }
            return mapper.writeValueAsBytes(element);
        } catch (com.fasterxml.jackson.core.JsonProcessingException error) {
            throw new IllegalStateException("anomaly serialization failed", error);
        }
    }
}
