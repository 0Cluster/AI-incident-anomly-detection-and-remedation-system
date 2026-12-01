package com.platform.detection.lakehouse;

import com.platform.detection.model.Event;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Deterministic bounded aggregate fixture.
 *
 * <p>A five-minute window contains 260 failed {@code payment.failed} events.
 * At the Day 7 defaults (ratio &gt; 0.15 and at least 50 errors/minute) both
 * rules fire: ratio = 1.0 and rate = 52.0 errors/minute. A final event ten
 * seconds after the window advances the watermark past the window end without
 * closing a second alerting window.</p>
 */
public final class LakehouseSmokeFixture {

    public static final String SOURCE = "checkout-api";
    public static final String EVENT_TYPE = "payment.failed";
    public static final String WINDOW_START = "2026-01-01T00:00:00Z";
    public static final String WINDOW_END = "2026-01-01T00:05:00Z";
    public static final long TOTAL_COUNT = 260L;
    public static final long ERROR_COUNT = 260L;
    public static final double ERROR_RATIO = 1.0;
    public static final double ERRORS_PER_MINUTE = 52.0;

    private static final Instant BASE = Instant.parse(WINDOW_START);
    private static final int FAILED_EVENT_COUNT = (int) TOTAL_COUNT;
    private static final long WATERMARK_ADVANCE_SECONDS = 310L;

    private LakehouseSmokeFixture() {
    }

    public static List<Event> events() {
        List<Event> events = new ArrayList<>(FAILED_EVENT_COUNT + 1);
        for (int i = 0; i < FAILED_EVENT_COUNT; i++) {
            events.add(new Event(
                    "day8-smoke-error-" + i,
                    EVENT_TYPE,
                    SOURCE,
                    BASE.plusSeconds(i).toEpochMilli()));
        }
        events.add(new Event(
                "day8-smoke-watermark-advance",
                "payment.succeeded",
                SOURCE,
                BASE.plusSeconds(WATERMARK_ADVANCE_SECONDS).toEpochMilli()));
        return List.copyOf(events);
    }
}
