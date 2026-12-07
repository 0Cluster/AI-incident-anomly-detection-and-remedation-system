package com.platform.detection.rules;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Loads a bounded detector rule snapshot from the durable rule table.
 *
 * <p>The pure {@link #resolve} step is separate from JDBC: it selects the
 * highest version for one tenant/detector and validates every numeric field
 * before a snapshot can reach the Flink operator. Invalid rows are ignored
 * rather than weakening bounds; an empty table means the caller keeps its
 * environment defaults.</p>
 */
public final class DetectionRuleStore {

    private static final String SELECT = """
            SELECT tenant_id, detector_id, version, window_size, ewma_alpha,
                   mad_threshold, min_samples, cooldown_seconds, updated_at
            FROM service_detector_configs
            WHERE tenant_id = ? AND detector_id = ?
            ORDER BY version DESC
            """;

    public static final int MAX_ROWS = 1_024;

    private DetectionRuleStore() {
    }

    /** One untrusted row, exactly as read from the database. */
    public record DetectorConfigRow(
            String tenantId,
            String detectorId,
            int version,
            int windowSize,
            double ewmaAlpha,
            double madThreshold,
            int minSamples,
            int cooldownSeconds,
            Instant updatedAt) {
    }

    /**
     * Resolve the highest valid version for one tenant/detector. Rows that
     * carry non-finite values, impossible versions, or stale timestamps are
     * ignored. Returns null when there is no usable rule.
     */
    public static RuntimeRuleSet resolve(
            String tenantId,
            String detectorId,
            List<DetectorConfigRow> rows,
            int defaultMaxSeries) {
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(detectorId, "detectorId");
        Objects.requireNonNull(rows, "rows");
        return rows.stream()
                .filter(row -> tenantId.equals(row.tenantId()))
                .filter(row -> detectorId.equals(row.detectorId()))
                .filter(row -> row.version() > 0)
                .filter(row -> row.updatedAt() != null)
                .filter(row -> Double.isFinite(row.ewmaAlpha()))
                .filter(row -> Double.isFinite(row.madThreshold()))
                .sorted(Comparator.comparingInt(DetectorConfigRow::version).reversed())
                .map(row -> {
                    try {
                        return new RuntimeRuleSet(
                                tenantId,
                                detectorId,
                                row.version(),
                                row.windowSize(),
                                row.ewmaAlpha(),
                                row.madThreshold(),
                                row.minSamples(),
                                defaultMaxSeries,
                                Math.multiplyExact(row.cooldownSeconds(), 1_000L),
                                row.updatedAt());
                    } catch (IllegalArgumentException | ArithmeticException invalid) {
                        // An invalid newer version never blocks a valid older one.
                        return null;
                    }
                })
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(null);
    }

    /** Read at most {@link #MAX_ROWS} rows with a bounded statement timeout. */
    public static List<DetectorConfigRow> load(
            Connection connection, String tenantId, String detectorId) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        List<DetectorConfigRow> rows = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(SELECT)) {
            statement.setString(1, tenantId);
            statement.setString(2, detectorId);
            statement.setQueryTimeout(5);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next() && rows.size() < MAX_ROWS) {
                    rows.add(new DetectorConfigRow(
                            result.getString("tenant_id"),
                            result.getString("detector_id"),
                            result.getInt("version"),
                            result.getInt("window_size"),
                            result.getDouble("ewma_alpha"),
                            result.getDouble("mad_threshold"),
                            result.getInt("min_samples"),
                            result.getInt("cooldown_seconds"),
                            result.getObject("updated_at", LocalDateTime.class)
                                    .toInstant(ZoneOffset.UTC)));
                }
            }
        }
        return List.copyOf(rows);
    }
}
