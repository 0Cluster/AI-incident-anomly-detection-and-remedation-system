package com.platform.ingestion.ratelimit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.util.List;
import java.util.Objects;

/**
 * Atomic Redis sliding-window limiter.
 *
 * <p>All time decisions use Redis server {@code TIME}, not the application
 * host clock. One Lua invocation prunes old members, checks for a retry of an
 * already-admitted request ID, counts the window, rejects or adds the request,
 * and refreshes the key TTL. No separate {@code ZCARD}/{@code ZADD} calls can
 * interleave, so multiple application instances sharing the same Redis key
 * observe the same quota.</p>
 *
 * <p>The sorted-set member is the event ID. A repeated admitted event ID that
 * is still present is allowed without adding another slot; it is not a
 * durable deduplication proof. MySQL's unique event ID remains the durable
 * idempotency guard.</p>
 */
public final class RedisSlidingWindowRateLimiter implements RateLimiter, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RedisSlidingWindowRateLimiter.class);

    private static final String SCRIPT = """
            local key = KEYS[1]
            local window = tonumber(ARGV[1])
            local quota = tonumber(ARGV[2])
            local member = ARGV[3]

            if window == nil or window <= 0 or quota == nil or quota <= 0 then
              return redis.error_reply('invalid rate-limit arguments')
            end
            if member == nil or member == '' then
              return redis.error_reply('request id must not be empty')
            end

            local now = redis.call('TIME')
            local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
            local cutoff = now_ms - window

            redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
            local count = redis.call('ZCARD', key)

            local existing_score = redis.call('ZSCORE', key, member)
            if existing_score then
              return {1, count, 0, 1}
            end

            if count >= quota then
              local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
              local retry_ms = window
              if oldest[2] then
                retry_ms = (tonumber(oldest[2]) + window) - now_ms
                if retry_ms < 1 then
                  retry_ms = 1
                end
              end
              return {0, count, retry_ms, 0}
            end

            redis.call('ZADD', key, now_ms, member)
            redis.call('PEXPIRE', key, window)
            return {1, count + 1, 0, 0}
            """;

    private final JedisPool pool;
    private final String keyPrefix;
    private final long windowMs;
    private final int quota;
    private final boolean failOpen;

    public RedisSlidingWindowRateLimiter(
            String host,
            int port,
            String password,
            int database,
            long timeoutMs,
            String keyPrefix,
            long windowMs,
            int quota,
            boolean failOpen) {
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("host must not be blank");
        }
        if (port <= 0 || port > 65_535) {
            throw new IllegalArgumentException("port must be between 1 and 65535");
        }
        if (database < 0 || database > 15) {
            throw new IllegalArgumentException("database must be between 0 and 15");
        }
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("timeoutMs must be > 0");
        }
        if (keyPrefix == null || keyPrefix.isBlank()) {
            throw new IllegalArgumentException("keyPrefix must not be blank");
        }
        if (windowMs <= 0) {
            throw new IllegalArgumentException("windowMs must be > 0");
        }
        if (quota <= 0) {
            throw new IllegalArgumentException("quota must be > 0");
        }
        this.keyPrefix = keyPrefix;
        this.windowMs = windowMs;
        this.quota = quota;
        this.failOpen = failOpen;

        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(8);
        poolConfig.setMinIdle(0);
        poolConfig.setTestOnBorrow(true);
        DefaultJedisClientConfig clientConfig = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis((int) timeoutMs)
                .socketTimeoutMillis((int) timeoutMs)
                .password(password == null || password.isBlank() ? null : password)
                .database(database)
                .build();
        this.pool = new JedisPool(poolConfig, new HostAndPort(host, port), clientConfig);
    }

    @Override
    public RateLimitDecision check(String tenantKey, String requestId) {
        if (tenantKey == null || tenantKey.isBlank()) {
            throw new IllegalArgumentException("tenantKey must not be blank");
        }
        if (requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("requestId must not be blank");
        }
        String key = keyPrefix + ':' + tenantKey;
        try (Jedis jedis = pool.getResource()) {
            Object raw = jedis.eval(
                    SCRIPT,
                    List.of(key),
                    List.of(Long.toString(windowMs), Integer.toString(quota), requestId));
            if (!(raw instanceof List<?> values) || values.size() < 4) {
                throw new IllegalStateException("Unexpected Redis limiter reply: " + raw);
            }
            boolean allowed = number(values.get(0)) == 1L;
            long count = number(values.get(1));
            long retryMs = number(values.get(2));
            boolean duplicate = number(values.get(3)) == 1L;
            if (allowed) {
                return RateLimitDecision.allowed(count, duplicate);
            }
            long retrySeconds = Math.max(1, (retryMs + 999) / 1_000);
            LOG.info("rate limit denied tenant={} requestId={} count={} quota={} retryAfterSeconds={}",
                    tenantKey, requestId, count, quota, retrySeconds);
            return RateLimitDecision.denied(count, retrySeconds);
        } catch (RuntimeException ex) {
            if (failOpen) {
                LOG.warn("rate limiter unavailable; fail-open policy allows request "
                                + "tenant={} requestId={} error={}",
                        tenantKey, requestId, ex.toString());
                return RateLimitDecision.degradedAllow();
            }
            LOG.warn("rate limiter unavailable; fail-closed policy rejects request "
                            + "tenant={} requestId={} error={}",
                    tenantKey, requestId, ex.toString());
            return RateLimitDecision.unavailable();
        }
    }

    private static long number(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        throw new IllegalStateException("Unexpected limiter reply value: " + value);
    }

    @Override
    public void close() {
        pool.close();
    }
}
