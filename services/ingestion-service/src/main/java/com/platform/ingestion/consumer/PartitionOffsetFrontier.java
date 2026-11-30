package com.platform.ingestion.consumer;

import java.util.TreeSet;

/**
 * Contiguous completion frontier for one partition. The consumer currently
 * dispatches at most one record per partition at a time, but the frontier is
 * deliberately out-of-order safe and tested: completing a higher offset cannot
 * move the commit point past an unfinished lower offset.
 */
public final class PartitionOffsetFrontier {

    private long nextOffset = -1L;
    private final TreeSet<Long> completed = new TreeSet<>();

    public boolean isInitialized() {
        return nextOffset >= 0L;
    }

    public long nextOffset() {
        return nextOffset;
    }

    public void initialize(long offset) {
        if (offset < 0L) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (nextOffset < 0L) {
            nextOffset = offset;
        }
    }

    /**
     * Advances over offsets that Kafka will not deliver (for example a
     * compacted gap). Call only when there is no unfinished lower-offset work.
     */
    public void advanceTo(long offset) {
        if (offset < 0L) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (nextOffset < 0L || offset > nextOffset) {
            nextOffset = offset;
            completed.headSet(nextOffset).clear();
        }
    }

    public void complete(long offset) {
        if (offset < 0L) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (nextOffset < 0L) {
            nextOffset = offset;
        }
        if (offset < nextOffset) {
            return;
        }
        completed.add(offset);
        while (completed.remove(nextOffset)) {
            nextOffset++;
        }
    }
}
