package com.platform.ingestion.persistence;

/**
 * Trusted source of the ownership epoch used for incident writes.
 *
 * <p>This is the only sanctioned seam between the incident store and an
 * ownership/lease authority. Implementations must obtain the value from
 * trusted infrastructure that actually owns the incident. They must never read
 * an epoch from an HTTP header, request body, log line, or other client-controlled
 * input.</p>
 *
 * <p>The actual lease issuer, leader election, Raft implementation, and
 * distributed lock are deliberately outside this repository. No concrete
 * provider is shipped: exposing a fake local provider would make a single-JVM
 * value look like distributed leadership. A future deployment must supply a
 * real implementation backed by its consensus/lease system.</p>
 */
@FunctionalInterface
public interface TrustedIncidentEpochProvider {

    /**
     * Returns the fencing epoch on whose behalf this trusted process is acting
     * for the incident. The database still decides whether the token is
     * current; this method never grants ownership by itself.
     */
    long currentEpoch(String incidentId);
}
