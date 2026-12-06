package com.platform.operations.trace;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TraceContextTest {
    @Test
    void parsesValidTraceparentAndRejectsInvalidOnes() {
        String header = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        TraceContext context = TraceContext.parse(header);
        assertThat(context).isNotNull();
        assertThat(context.traceparent()).isEqualTo(header);
        assertThat(context.traceId()).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
        assertThat(context.spanId()).isEqualTo("00f067aa0ba902b7");

        assertThat(TraceContext.parse(null)).isNull();
        assertThat(TraceContext.parse("")).isNull();
        assertThat(TraceContext.parse("00-00000000000000000000000000000000-00f067aa0ba902b7-01"))
                .isNull();
        assertThat(TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"))
                .isNull();
        assertThat(TraceContext.parse("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"))
                .isNull();
        assertThat(TraceContext.parse("00-xyz-00f067aa0ba902b7-01")).isNull();
        assertThat(TraceContext.parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"))
                .isNull();
        assertThat(TraceContext.parse("x".repeat(200))).isNull();
    }

    @Test
    void newTraceAndChildHaveValidDistinctIds() {
        TraceContext root = TraceContext.newTrace();
        TraceContext child = root.child();
        assertThat(root.traceparent()).matches("^00-[0-9a-f]{32}-[0-9a-f]{16}-01$");
        assertThat(child.traceId()).isEqualTo(root.traceId());
        assertThat(child.spanId()).isNotEqualTo(root.spanId());
        assertThat(TraceContext.parse(child.traceparent())).isNotNull();
    }
}
