package com.platform.ingestion.integration;

import com.platform.ingestion.ratelimit.RedisSlidingWindowRateLimiter;
import org.junit.jupiter.api.Assumptions;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.exceptions.JedisException;

import java.util.Collection;

final class RedisTestSupport {

    private static final String HOST = env("DAY3_REDIS_HOST", "127.0.0.1");
    private static final String PORT = env("DAY3_REDIS_PORT", "6379");
    private static final String PASSWORD = firstNonBlank(
            System.getenv("DAY3_REDIS_PASSWORD"),
            System.getenv("INGESTION_REDIS_PASSWORD"),
            "");
    private static final int DATABASE = Integer.parseInt(env("DAY3_REDIS_TEST_DATABASE", "15"));

    private RedisTestSupport() {
    }

    static void requireAvailable() {
        Assumptions.assumeTrue(ping(), "Redis is not available for integration tests");
    }

    static redis.clients.jedis.JedisPool createPool() {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(4);
        DefaultJedisClientConfig clientConfig = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(500)
                .socketTimeoutMillis(500)
                .password(PASSWORD.isBlank() ? null : PASSWORD)
                .database(DATABASE)
                .build();
        return new JedisPool(poolConfig, new HostAndPort(HOST, Integer.parseInt(PORT)), clientConfig);
    }

    static RedisSlidingWindowRateLimiter limiter(
            String prefix, long windowMs, int quota, boolean failOpen) {
        return new RedisSlidingWindowRateLimiter(
                HOST, Integer.parseInt(PORT), PASSWORD, DATABASE, 500,
                prefix, windowMs, quota, failOpen);
    }

    static RedisSlidingWindowRateLimiter unavailableLimiter(boolean failOpen) {
        return new RedisSlidingWindowRateLimiter(
                "127.0.0.1", 6399, "", 15, 150,
                "day3test:unavailable", 1_000, 1, failOpen);
    }

    static String key(String prefix, String tenant) {
        return prefix + ':' + tenant;
    }

    static void deleteKeys(String prefix, Collection<String> tenants) {
        try (JedisPool pool = createPool(); Jedis jedis = pool.getResource()) {
            for (String tenant : tenants) {
                jedis.del(key(prefix, tenant));
            }
        } catch (JedisException ignored) {
            // Test cleanup is best-effort; keys also have a PEXPIRE bound.
        }
    }

    static String redisVersion() {
        try (JedisPool pool = createPool(); Jedis jedis = pool.getResource()) {
            for (String line : jedis.info("server").split("\\R")) {
                if (line.startsWith("redis_version:")) {
                    return line.substring("redis_version:".length()).trim();
                }
            }
        }
        return "unknown";
    }

    private static boolean ping() {
        try (JedisPool pool = createPool(); Jedis jedis = pool.getResource()) {
            return "PONG".equalsIgnoreCase(jedis.ping());
        } catch (RuntimeException ex) {
            return false;
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return "";
    }
}
