package com.platform.ingestion.persistence;

/**
 * A writer attempted to act with an ownership epoch older than the epoch stored
 * on the incident. The database rejected the registration or protected update.
 */
public final class StaleEpochException extends RuntimeException {

    private final String incidentId;
    private final long suppliedEpoch;
    private final long currentEpoch;

    public StaleEpochException(String incidentId, long suppliedEpoch, long currentEpoch) {
        super("Stale fencing epoch for incident " + incidentId
                + ": supplied=" + suppliedEpoch + ", current=" + currentEpoch);
        this.incidentId = incidentId;
        this.suppliedEpoch = suppliedEpoch;
        this.currentEpoch = currentEpoch;
    }

    public String incidentId() {
        return incidentId;
    }

    public long suppliedEpoch() {
        return suppliedEpoch;
    }

    public long currentEpoch() {
        return currentEpoch;
    }
}
