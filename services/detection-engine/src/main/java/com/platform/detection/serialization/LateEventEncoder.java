package com.platform.detection.serialization;

import com.platform.detection.json.DetectionJson;
import com.platform.detection.model.Event;
import org.apache.flink.api.common.serialization.Encoder;

import java.io.IOException;
import java.io.OutputStream;

/**
 * Local-only late-event sink format. There is no existing late-data Kafka topic
 * contract in this repository, so too-late records are deliberately written to
 * a configurable file path rather than invented onto a production topic.
 */
public final class LateEventEncoder implements Encoder<Event> {

    private static final long serialVersionUID = 1L;

    @Override
    public void encode(Event element, OutputStream stream) throws IOException {
        stream.write(DetectionJson.mapper().writeValueAsBytes(element));
        stream.write('\n');
    }
}
