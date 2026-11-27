package com.platform.ingestion.persistence;

/**
 * Result of a successful epoch-registration call.
 */
public enum EpochRegistrationResult {
    /**
     * The supplied epoch was greater than the stored epoch and is now stored.
     */
    REGISTERED,
    /**
     * The supplied epoch already equals the stored epoch. Registration is an
     * explicit no-op and is safe to retry; a lower epoch is never idempotent.
     */
    IDEMPOTENT
}
