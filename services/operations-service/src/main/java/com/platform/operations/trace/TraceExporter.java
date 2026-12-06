package com.platform.operations.trace;

import java.util.List;

/** Exports finished spans. Implementations must isolate their own failures. */
public interface TraceExporter extends AutoCloseable {
    void export(List<SpanData> spans);

    @Override
    default void close() {
    }
}
