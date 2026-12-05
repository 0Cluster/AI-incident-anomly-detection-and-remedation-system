package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.platform.operations.Model.JobRequest;

import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.Map;

/** Canonical SHA-256 intent digest shared by every repository. */
public final class IntentDigest {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    private IntentDigest() {}

    public static String of(JobRequest request) {
        try {
            Map<String, Object> canonical = new LinkedHashMap<>();
            canonical.put("agent_id", request.agentId());
            canonical.put("host_id", request.hostId());
            canonical.put("operation_id", request.operationId());
            canonical.put("operation_version", request.operationVersion());
            canonical.put("parameter_hash", request.parameterHash());
            canonical.put("playbook_version", request.playbookVersion());
            canonical.put("tenant_id", request.tenantId());
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(MAPPER.writeValueAsBytes(canonical));
            StringBuilder out = new StringBuilder(hash.length * 2);
            for (byte value : hash) {
                out.append(String.format("%02x", value));
            }
            return out.toString();
        } catch (Exception error) {
            throw new IllegalStateException("digest_failed", error);
        }
    }
}
