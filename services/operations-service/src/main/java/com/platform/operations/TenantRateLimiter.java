package com.platform.operations;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Per-tenant token bucket with a bounded tenant table (least-recently-used
 * eviction).
 *
 * <p>Time is caller-supplied so behaviour is deterministic in tests. A tenant
 * not seen for a full refill period starts full again. Disabled when the rate
 * is zero.</p>
 */
public final class TenantRateLimiter {
    public static final int MAX_TENANTS = 10_000;

    public record Config(int permitsPerMinute, int burst) {
        public Config {
            if (permitsPerMinute < 0 || permitsPerMinute > 1_000_000) {
                throw new IllegalArgumentException("permits_per_minute out of bounds");
            }
            if (burst < 1 || burst > 100_000) {
                throw new IllegalArgumentException("burst out of bounds");
            }
        }

        public boolean enabled() {
            return permitsPerMinute > 0;
        }
    }

    public record Decision(boolean allowed, long retryAfterSeconds, double remaining) {
    }

    private static final class Bucket {
        double tokens;
        long updatedAtMs;

        Bucket(double tokens, long updatedAtMs) {
            this.tokens = tokens;
            this.updatedAtMs = updatedAtMs;
        }
    }

    private final Config config;
    private final LinkedHashMap<String, Bucket> buckets = new LinkedHashMap<>(16, 0.75f, true);

    public TenantRateLimiter(Config config) {
        this.config = config;
    }

    public Config config() {
        return config;
    }

    public synchronized Decision acquire(String tenantId, long nowMs) {
        if (tenantId == null || tenantId.isEmpty()) {
            return new Decision(false, 1, 0);
        }
        if (!config.enabled()) {
            return new Decision(true, 0, config.burst());
        }
        Bucket bucket = buckets.get(tenantId);
        if (bucket == null) {
            while (buckets.size() >= MAX_TENANTS) {
                Iterator<String> iterator = buckets.keySet().iterator();
                if (iterator.hasNext()) {
                    iterator.next();
                    iterator.remove();
                }
            }
            bucket = new Bucket(config.burst(), nowMs);
        }
        double perMs = config.permitsPerMinute() / 60_000.0;
        long elapsed = Math.max(0, nowMs - bucket.updatedAtMs);
        bucket.tokens = Math.min(config.burst(), bucket.tokens + elapsed * perMs);
        bucket.updatedAtMs = Math.max(bucket.updatedAtMs, nowMs);
        if (bucket.tokens >= 1.0) {
            bucket.tokens -= 1.0;
            buckets.put(tenantId, bucket);
            return new Decision(true, 0, bucket.tokens);
        }
        double missing = 1.0 - bucket.tokens;
        long retryAfter = perMs > 0 ? (long) Math.ceil(missing / perMs / 1_000.0) : 60;
        return new Decision(false, Math.max(1, Math.min(retryAfter, 60)), bucket.tokens);
    }

    public synchronized int trackedTenants() {
        return buckets.size();
    }

    public synchronized Map<String, Double> snapshot() {
        Map<String, Double> result = new LinkedHashMap<>();
        for (Map.Entry<String, Bucket> entry : buckets.entrySet()) {
            result.put(entry.getKey(), entry.getValue().tokens);
        }
        return result;
    }
}
