package com.platform.ingestion.api;

import java.util.List;

/**
 * RFC 7807 problem details. Jackson is configured with NON_NULL inclusion, so
 * the optional errors array disappears rather than becoming null.
 */
public record ProblemResponse(
        String type,
        String title,
        int status,
        String detail,
        String instance,
        List<FieldErrorResponse> errors) {
}
