package com.platform.operations;

import com.platform.operations.Model.Job;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Versioned `job.authorized` payload published to `jobs.requested.v1`.
 *
 * <p>The execution plane re-hashes {@code arguments}, re-checks the tenant and
 * operation, and signs its own grant. This payload is an intent record, not an
 * authority claim.</p>
 */
public final class JobAuthorizedEvent {
    public static final int SCHEMA_VERSION = 1;
    public static final String EVENT_TYPE = "job.authorized";

    private JobAuthorizedEvent() {}

    public static Map<String, Object> payload(Job job) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("schema_version", SCHEMA_VERSION);
        payload.put("event_type", EVENT_TYPE);
        payload.put("tenant_id", job.request().tenantId());
        payload.put("job_id", job.jobId());
        payload.put("state", job.state());
        payload.put("grant_id", job.grantId() == null ? "" : job.grantId());
        payload.put("operation_id", job.request().operationId());
        payload.put("operation_version", job.request().operationVersion());
        payload.put("parameter_hash", job.request().parameterHash());
        payload.put("playbook_version", job.request().playbookVersion());
        payload.put("arguments", job.request().arguments());
        return payload;
    }
}
