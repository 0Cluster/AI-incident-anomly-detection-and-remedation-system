package com.platform.detection.model;

import java.io.Serializable;

/**
 * Versioned alert emitted to {@code incidents.v1}.
 *
 * <p>No pre-existing incidents.v1 schema was present in this repository at
 * Day 7. This class is the documented schemaVersion=1 proposal: ISO-8601
 * window boundaries, the actual (source, eventType) grouping identity, both
 * counts, both derived rates and the rule identifier. The alertId is stable
 * for a given rule + grouping + window, so downstream consumers can deduplicate
 * replayed alerts.</p>
 */
public class IncidentAlert implements Serializable {

    private static final long serialVersionUID = 1L;

    private int schemaVersion = 1;
    private String alertId;
    private String ruleId;
    private String windowStart;
    private String windowEnd;
    private String source;
    private String eventType;
    private long totalCount;
    private long errorCount;
    private double errorRatio;
    private double errorsPerMinute;

    public IncidentAlert() {
    }

    public IncidentAlert(
            String alertId,
            String ruleId,
            String windowStart,
            String windowEnd,
            String source,
            String eventType,
            long totalCount,
            long errorCount,
            double errorRatio,
            double errorsPerMinute) {
        this.schemaVersion = 1;
        this.alertId = alertId;
        this.ruleId = ruleId;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.source = source;
        this.eventType = eventType;
        this.totalCount = totalCount;
        this.errorCount = errorCount;
        this.errorRatio = errorRatio;
        this.errorsPerMinute = errorsPerMinute;
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaVersion(int schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public String getAlertId() {
        return alertId;
    }

    public void setAlertId(String alertId) {
        this.alertId = alertId;
    }

    public String getRuleId() {
        return ruleId;
    }

    public void setRuleId(String ruleId) {
        this.ruleId = ruleId;
    }

    public String getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(String windowStart) {
        this.windowStart = windowStart;
    }

    public String getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(String windowEnd) {
        this.windowEnd = windowEnd;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public long getTotalCount() {
        return totalCount;
    }

    public void setTotalCount(long totalCount) {
        this.totalCount = totalCount;
    }

    public long getErrorCount() {
        return errorCount;
    }

    public void setErrorCount(long errorCount) {
        this.errorCount = errorCount;
    }

    public double getErrorRatio() {
        return errorRatio;
    }

    public void setErrorRatio(double errorRatio) {
        this.errorRatio = errorRatio;
    }

    public double getErrorsPerMinute() {
        return errorsPerMinute;
    }

    public void setErrorsPerMinute(double errorsPerMinute) {
        this.errorsPerMinute = errorsPerMinute;
    }

    @Override
    public String toString() {
        return "IncidentAlert[alertId=" + alertId
                + ", ruleId=" + ruleId
                + ", windowStart=" + windowStart
                + ", windowEnd=" + windowEnd
                + ", source=" + source
                + ", eventType=" + eventType
                + ", totalCount=" + totalCount
                + ", errorCount=" + errorCount
                + ", errorRatio=" + errorRatio
                + ", errorsPerMinute=" + errorsPerMinute
                + "]";
    }
}
