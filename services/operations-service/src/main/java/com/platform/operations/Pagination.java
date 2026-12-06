package com.platform.operations;

import com.sun.net.httpserver.HttpExchange;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Bounded offset pagination for the read APIs.
 *
 * <p>`limit` defaults to 50 and is capped at 200; `offset` is capped at one
 * million. Invalid values are a 400, not silently clamped. The response keeps
 * the existing resource key and adds `limit`, `offset`, `total`, and
 * `next_offset` (null on the last page).</p>
 */
public final class Pagination {
    public static final int DEFAULT_LIMIT = 50;
    public static final int MAX_LIMIT = 200;
    public static final int MAX_OFFSET = 1_000_000;

    private final int limit;
    private final int offset;

    private Pagination(int limit, int offset) {
        this.limit = limit;
        this.offset = offset;
    }

    public static Pagination from(HttpExchange exchange) {
        String rawLimit = query(exchange, "limit");
        String rawOffset = query(exchange, "offset");
        int limit = rawLimit == null ? DEFAULT_LIMIT : parse(rawLimit, "limit");
        int offset = rawOffset == null ? 0 : parse(rawOffset, "offset");
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("limit_out_of_range");
        }
        if (offset < 0 || offset > MAX_OFFSET) {
            throw new IllegalArgumentException("offset_out_of_range");
        }
        return new Pagination(limit, offset);
    }

    public int limit() {
        return limit;
    }

    public int offset() {
        return offset;
    }

    /** Page a list and wrap it under `resourceKey` with metadata. */
    public <T> Map<String, Object> page(List<T> all, String resourceKey) {
        List<T> items;
        if (offset >= all.size()) {
            items = List.of();
        } else {
            int end = Math.min(all.size(), offset + limit);
            items = new ArrayList<>(all.subList(offset, end));
        }
        Integer nextOffset = offset + items.size() < all.size() ? offset + items.size() : null;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(resourceKey, items);
        result.put("limit", limit);
        result.put("offset", offset);
        result.put("total", all.size());
        result.put("next_offset", nextOffset);
        return result;
    }

    private static int parse(String value, String field) {
        if (value.isEmpty() || value.length() > 10) {
            throw new IllegalArgumentException(field + "_invalid");
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException(field + "_invalid");
        }
    }

    /** First value of a query parameter, decoded, or null. */
    static String query(HttpExchange exchange, String name) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query == null || query.length() > 4_096) {
            return null;
        }
        for (String pair : query.split("&")) {
            String[] entry = pair.split("=", 2);
            if (entry.length == 2 && entry[0].equals(name)) {
                return java.net.URLDecoder.decode(entry[1], StandardCharsets.UTF_8);
            }
        }
        return null;
    }
}
