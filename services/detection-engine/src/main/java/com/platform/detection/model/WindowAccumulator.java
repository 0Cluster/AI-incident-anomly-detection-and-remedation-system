package com.platform.detection.model;

import java.io.Serializable;

/** Compact per-window state: two long counters, never a list of events. */
public class WindowAccumulator implements Serializable {

    private static final long serialVersionUID = 1L;

    private long totalCount;
    private long errorCount;

    public WindowAccumulator() {
    }

    public WindowAccumulator(long totalCount, long errorCount) {
        this.totalCount = totalCount;
        this.errorCount = errorCount;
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

    public void add(boolean error) {
        totalCount++;
        if (error) {
            errorCount++;
        }
    }

    public void add(long totalDelta, long errorDelta) {
        totalCount += totalDelta;
        errorCount += errorDelta;
    }

    public WindowAccumulator copy() {
        return new WindowAccumulator(totalCount, errorCount);
    }

    @Override
    public String toString() {
        return "WindowAccumulator[totalCount=" + totalCount
                + ", errorCount=" + errorCount
                + "]";
    }
}
