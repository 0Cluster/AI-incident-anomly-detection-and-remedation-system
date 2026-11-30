package com.platform.detection.source;

import com.platform.detection.model.Event;
import com.platform.detection.model.InvalidEvent;
import com.platform.detection.model.RawKafkaEvent;
import com.platform.detection.parser.EventParser;
import com.platform.detection.parser.InvalidEventException;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Converts raw bytes into validated event facts. Invalid records are a
 * permanent failure and go to the existing {@code events.dlq.v1} contract;
 * they never enter the window operator.
 */
public final class EventParseFunction extends ProcessFunction<RawKafkaEvent, Event> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<InvalidEvent> INVALID_TAG =
            new OutputTag<>("invalid-events", TypeInformation.of(InvalidEvent.class));

    private final int maxRecordBytes;
    private final int maxPayloadBytes;
    private final int maxPayloadDepth;

    private transient EventParser parser;

    public EventParseFunction(int maxRecordBytes, int maxPayloadBytes, int maxPayloadDepth) {
        this.maxRecordBytes = maxRecordBytes;
        this.maxPayloadBytes = maxPayloadBytes;
        this.maxPayloadDepth = maxPayloadDepth;
    }

    @Override
    public void open(OpenContext openContext) {
        parser = new EventParser(maxRecordBytes, maxPayloadBytes, maxPayloadDepth);
    }

    @Override
    public void processElement(
            RawKafkaEvent raw, Context context, Collector<Event> out) {
        try {
            out.collect(parser.parse(raw));
        } catch (InvalidEventException ex) {
            context.output(
                    INVALID_TAG,
                    new InvalidEvent(raw, ex.eventId(), EventParser.sanitize(ex.reason())));
        }
    }
}
