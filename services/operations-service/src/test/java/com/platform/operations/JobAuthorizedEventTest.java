package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.platform.operations.Model.Job;
import com.platform.operations.Model.JobRequest;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JobAuthorizedEventTest {
    @Test
    void payloadCarriesTheExactApprovedIntent() throws Exception {
        JobRequest request = new JobRequest(
                "tenant-a", "host-1", "agent-1", "service.restart", 1,
                "5c92edd0a948498c3297e16c3ac07080cacd99a84d8ac8cad52612d2ddb630b5",
                3, "operator-1", Map.of("unit", "capstone-demo.service"));
        Job job = new Job(
                "job-1", request, "AUTHORIZED", "3", "dec-1", "approval-1",
                "grant-1", Instant.parse("2026-01-01T00:00:00Z"));

        Map<String, Object> payload = JobAuthorizedEvent.payload(job);
        assertThat(payload)
                .containsEntry("schema_version", 1)
                .containsEntry("event_type", "job.authorized")
                .containsEntry("tenant_id", "tenant-a")
                .containsEntry("job_id", "job-1")
                .containsEntry("state", "AUTHORIZED")
                .containsEntry("operation_id", "service.restart")
                .containsEntry("parameter_hash", request.parameterHash())
                .containsEntry("arguments", Map.of("unit", "capstone-demo.service"));

        String json = new ObjectMapper().writeValueAsString(payload);
        assertThat(json).contains("\"arguments\":{\"unit\":\"capstone-demo.service\"}");
        assertThat(json).doesNotContain("private");
    }
}
