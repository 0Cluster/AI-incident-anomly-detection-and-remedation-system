package com.platform.ingestion.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

/**
 * Response writing is centralised so every endpoint uses the same charset,
 * cache policy and problem+json structure.
 */
public final class HttpResponses {

    public static final String JSON_CONTENT_TYPE = "application/json; charset=utf-8";
    public static final String PROBLEM_CONTENT_TYPE = "application/problem+json; charset=utf-8";

    private HttpResponses() {
    }

    public static void sendJson(
            HttpExchange exchange,
            ObjectMapper mapper,
            int status,
            Object body,
            String contentType) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    public static void sendProblem(
            HttpExchange exchange,
            ObjectMapper mapper,
            int status,
            String type,
            String title,
            String detail,
            String instance,
            List<FieldErrorResponse> errors) throws IOException {
        List<FieldErrorResponse> problemErrors =
                (errors == null || errors.isEmpty()) ? null : List.copyOf(errors);
        ProblemResponse problem = new ProblemResponse(type, title, status, detail, instance, problemErrors);
        sendJson(exchange, mapper, status, problem, PROBLEM_CONTENT_TYPE);
    }
}
