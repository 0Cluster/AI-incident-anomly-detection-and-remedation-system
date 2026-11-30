package com.platform.detection.source;

import com.platform.detection.model.RawKafkaEvent;
import com.platform.detection.parser.EventTimestampExtractor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;

/**
 * Consumes the raw Kafka bytes and forwards them with metadata. The connector
 * remains responsible for the byte-array deserializers; decoding and validation
 * happen in application code so malformed values are observable rather than
 * failing the source task.
 */
public final class RawKafkaEventDeserializationSchema
        implements KafkaRecordDeserializationSchema<RawKafkaEvent> {

    private static final long serialVersionUID = 1L;

    private final int maxRecordBytes;

    public RawKafkaEventDeserializationSchema(int maxRecordBytes) {
        if (maxRecordBytes <= 0) {
            throw new IllegalArgumentException("maxRecordBytes must be > 0");
        }
        this.maxRecordBytes = maxRecordBytes;
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<RawKafkaEvent> out)
            throws IOException {
        byte[] value = record.value();
        long eventTimeMillis = value != null && value.length <= maxRecordBytes
                ? EventTimestampExtractor.extractMillis(value)
                : Long.MIN_VALUE;
        out.collect(new RawKafkaEvent(
                record.topic(),
                record.partition(),
                record.offset(),
                record.timestamp(),
                record.key(),
                value,
                eventTimeMillis));
    }

    @Override
    public TypeInformation<RawKafkaEvent> getProducedType() {
        return TypeInformation.of(RawKafkaEvent.class);
    }
}
