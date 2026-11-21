package com.platform.ingestion.api;

import com.platform.ingestion.metrics.MetricsCollector;
import com.platform.ingestion.service.MalformedRequestException;
import com.sun.net.httpserver.HttpExchange;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * Reads an HTTP body with a hard byte ceiling.
 *
 * <p>Content-Length is a hint, never a guarantee: it can be absent (chunked
 * request) or lie. The loop counts every byte actually read and throws as soon
 * as the ceiling is crossed. A declared oversized length is rejected before
 * reading to avoid consuming unnecessary bandwidth.</p>
 *
 * <p>The metrics overload records actual body bytes read, including bytes read
 * before an oversized chunked body is rejected. It never counts headers or a
 * declared length that was rejected before reading.</p>
 */
public final class BoundedBodyReader {

    private static final int BUFFER_SIZE = 8_192;

    private BoundedBodyReader() {
    }

    public static byte[] read(HttpExchange exchange, int maxBytes) throws IOException {
        return read(exchange, maxBytes, null);
    }

    public static byte[] read(HttpExchange exchange, int maxBytes, MetricsCollector metrics)
            throws IOException {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be > 0");
        }

        String declared = exchange.getRequestHeaders().getFirst("Content-Length");
        if (declared != null && !declared.isBlank()) {
            long declaredLength;
            try {
                declaredLength = Long.parseLong(declared.trim());
            } catch (NumberFormatException ex) {
                throw new MalformedRequestException("Invalid Content-Length header", ex);
            }
            if (declaredLength < 0) {
                throw new MalformedRequestException("Invalid Content-Length header");
            }
            if (declaredLength > maxBytes) {
                throw new PayloadTooLargeException(maxBytes);
            }
        }

        ByteArrayOutputStream buffer = new ByteArrayOutputStream(Math.min(maxBytes, BUFFER_SIZE));
        try (InputStream input = exchange.getRequestBody()) {
            byte[] chunk = new byte[BUFFER_SIZE];
            int total = 0;
            int read;
            while ((read = input.read(chunk)) != -1) {
                if (metrics != null) {
                    metrics.addBytesRead(read);
                }
                total += read;
                if (total > maxBytes) {
                    throw new PayloadTooLargeException(maxBytes);
                }
                buffer.write(chunk, 0, read);
            }
        }
        return buffer.toByteArray();
    }
}
