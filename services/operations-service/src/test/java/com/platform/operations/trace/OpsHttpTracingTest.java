package com.platform.operations.trace;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.platform.operations.OpsHttpApi;
import com.platform.operations.OpsService;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class OpsHttpTracingTest {
    private static final String TRACEPARENT =
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    @Test
    void httpFacadePropagatesTraceparentAndExportsOneServerSpan() throws Exception {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        List<SpanData> exported = new CopyOnWriteArrayList<>();
        Tracing tracing = new Tracing(exported::addAll, 16, 4, 10, true);
        HttpServer server = new OpsHttpApi(
                mapper, new OpsService(mapper), null, tracing).createServer(0);
        server.start();
        try (HttpClient client = HttpClient.newHttpClient()) {
            String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1";
            HttpRequest request = HttpRequest.newBuilder(URI.create(base + "/policies"))
                    .header("X-Tenant-Id", "tenant-a")
                    .header("traceparent", TRACEPARENT)
                    .GET()
                    .build();
            HttpResponse<String> response = client.send(
                    request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            String outbound = response.headers().firstValue("traceparent").orElse("");
            assertThat(outbound).startsWith("00-4bf92f3577b34da6a3ce929d0e0e4736-");
            assertThat(outbound).endsWith("-01");

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (exported.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(exported).hasSize(1);
            SpanData span = exported.get(0);
            assertThat(span.traceId()).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
            assertThat(span.parentSpanId()).isEqualTo("00f067aa0ba902b7");
            assertThat(span.name()).isEqualTo("HTTP GET");
            assertThat(span.status()).isEqualTo("ok");
            assertThat(span.attributes()).containsEntry("http.status_code", "200");
            assertThat(span.endUnixNano()).isGreaterThanOrEqualTo(span.startUnixNano());
        } finally {
            tracing.close();
            server.stop(0);
        }
    }
}
