package com.platform.detection.lakehouse;

import com.platform.detection.model.IncidentAlert;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;

import java.time.Instant;
import java.util.Objects;

/**
 * Converts the Day 7 alert contract into Flink's internal row representation.
 * The column order must match {@link LakehouseTable#SCHEMA}; the Iceberg sink
 * validates that contract when the job graph is built.
 */
public final class IncidentAlertRowDataMapper
        implements MapFunction<IncidentAlert, RowData> {

    private static final long serialVersionUID = 1L;

    @Override
    public RowData map(IncidentAlert alert) {
        Objects.requireNonNull(alert, "alert must not be null");
        if (alert.getSchemaVersion() < 1) {
            throw new IllegalArgumentException("alert schemaVersion must be positive");
        }
        if (alert.getTotalCount() < 0
                || alert.getErrorCount() < 0
                || alert.getErrorCount() > alert.getTotalCount()) {
            throw new IllegalArgumentException(
                    "alert counts are inconsistent for alertId=" + alert.getAlertId());
        }
        if (!Double.isFinite(alert.getErrorRatio())
                || !Double.isFinite(alert.getErrorsPerMinute())) {
            throw new IllegalArgumentException(
                    "alert rates must be finite for alertId=" + alert.getAlertId());
        }

        return GenericRowData.of(
                alert.getSchemaVersion(),
                StringData.fromString(requireText(alert.getAlertId(), "alertId")),
                StringData.fromString(requireText(alert.getRuleId(), "ruleId")),
                TimestampData.fromInstant(parseInstant(alert.getWindowStart(), "windowStart")),
                TimestampData.fromInstant(parseInstant(alert.getWindowEnd(), "windowEnd")),
                StringData.fromString(requireText(alert.getSource(), "source")),
                StringData.fromString(requireText(alert.getEventType(), "eventType")),
                alert.getTotalCount(),
                alert.getErrorCount(),
                alert.getErrorRatio(),
                alert.getErrorsPerMinute());
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("alert " + field + " must not be blank");
        }
        return value;
    }

    private static Instant parseInstant(String value, String field) {
        try {
            return Instant.parse(requireText(value, field));
        } catch (RuntimeException ex) {
            throw new IllegalArgumentException(
                    "alert " + field + " must be an ISO-8601 instant", ex);
        }
    }
}
