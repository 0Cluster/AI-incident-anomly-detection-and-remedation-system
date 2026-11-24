package com.platform.ingestion.integration;

import com.platform.ingestion.ratelimit.RateLimitDecision;
import com.platform.ingestion.ratelimit.RedisSlidingWindowRateLimiter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfSystemProperty(named = "day3.it", matches = "true")
class RedisSlidingWindowRateLimiterIntegrationTest {

    private final String prefix = "day3test:" + UUID.randomUUID();
    private final Set<String> tenants = new HashSet<>();

    @BeforeAll
    static void requireRedis() {
        RedisTestSupport.requireAvailable();
        assertThat(RedisTestSupport.redisVersion()).startsWith("7.");
    }

    @AfterEach
    void cleanup() {
        RedisTestSupport.deleteKeys(prefix, tenants);
    }

    @Test
    void oneHundredOfOneHundredFiftyDistinctRequestsAreAdmittedInsideOneSecond() {
        String tenant = tenant("quota-150");
        try (RedisSlidingWindowRateLimiter limiter = RedisTestSupport.limiter(prefix, 1_000, 100, false)) {
            int allowed = 0;
            int denied = 0;
            long start = System.nanoTime();
            for (int i = 0; i < 150; i++) {
                RateLimitDecision decision = limiter.check(tenant, "request-" + i);
                if (decision.outcome() == RateLimitDecision.Outcome.ALLOWED) {
                    allowed++;
                } else if (decision.outcome() == RateLimitDecision.Outcome.DENIED) {
                    denied++;
                }
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

            System.out.println("day3-150-request-test elapsedMs=" + elapsedMs);
            assertThat(elapsedMs).isLessThan(1_000L);
            assertThat(allowed).isEqualTo(100);
            assertThat(denied).isEqualTo(50);
        }
    }

    @Test
    void concurrentDistinctRequestsCannotExceedTheQuota() throws Exception {
        String tenant = tenant("concurrent");
        AtomicInteger allowed = new AtomicInteger();
        AtomicInteger denied = new AtomicInteger();
        ExecutorService callers = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try (RedisSlidingWindowRateLimiter limiter =
                     RedisTestSupport.limiter(prefix, 10_000, 100, false)) {
            try {
                for (int i = 0; i < 150; i++) {
                    String requestId = "concurrent-" + i;
                    futures.add(callers.submit(() -> {
                        start.await();
                        RateLimitDecision decision = limiter.check(tenant, requestId);
                        if (decision.outcome() == RateLimitDecision.Outcome.ALLOWED) {
                            allowed.incrementAndGet();
                        } else {
                            denied.incrementAndGet();
                        }
                        return null;
                    }));
                }
                start.countDown();
                for (Future<?> future : futures) {
                    future.get(10, TimeUnit.SECONDS);
                }
            } finally {
                callers.shutdownNow();
            }
        } finally {
            callers.shutdownNow();
        }

        assertThat(allowed).hasValue(100);
        assertThat(denied).hasValue(50);
    }

    @Test
    void retryingAnAdmittedIdDoesNotConsumeAnotherSlot() {
        String tenant = tenant("retry");
        try (RedisSlidingWindowRateLimiter limiter = RedisTestSupport.limiter(prefix, 5_000, 2, false)) {
            RateLimitDecision first = limiter.check(tenant, "same-id");
            RateLimitDecision retry = limiter.check(tenant, "same-id");
            RateLimitDecision second = limiter.check(tenant, "different-id");
            RateLimitDecision over = limiter.check(tenant, "over-id");

            assertThat(first.outcome()).isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(retry.outcome()).isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(retry.duplicate()).isTrue();
            assertThat(retry.currentCount()).isEqualTo(1);
            assertThat(second.outcome()).isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(over.outcome()).isEqualTo(RateLimitDecision.Outcome.DENIED);
        }
    }

    @Test
    void differentTenantsUseDifferentKeysAndQuotas() {
        String first = tenant("tenant-a");
        String second = tenant("tenant-b");
        try (RedisSlidingWindowRateLimiter limiter = RedisTestSupport.limiter(prefix, 5_000, 2, false)) {
            assertThat(limiter.check(first, "a-1").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(limiter.check(first, "a-2").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(limiter.check(first, "a-3").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.DENIED);

            assertThat(limiter.check(second, "b-1").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(limiter.check(second, "b-2").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.ALLOWED);
        }
    }

    @Test
    void expiryRemovesOldMembersUsingRedisTime() throws Exception {
        String tenant = tenant("expiry");
        try (RedisSlidingWindowRateLimiter limiter = RedisTestSupport.limiter(prefix, 150, 1, false)) {
            assertThat(limiter.check(tenant, "expiry-1").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(limiter.check(tenant, "expiry-2").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.DENIED);

            long sleepStart = System.nanoTime();
            Thread.sleep(250);
            long sleptMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sleepStart);

            assertThat(limiter.check(tenant, "expiry-3").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            System.out.println("day3-expiry-test sleptMs=" + sleptMs + " windowMs=150");
        }
    }

    @Test
    void redisOutageIsExplicitUnderBothPolicies() {
        try (RedisSlidingWindowRateLimiter failClosed =
                     RedisTestSupport.unavailableLimiter(false)) {
            assertThat(failClosed.check("tenant", "request").outcome())
                    .isEqualTo(RateLimitDecision.Outcome.UNAVAILABLE);
        }
        try (RedisSlidingWindowRateLimiter failOpen =
                     RedisTestSupport.unavailableLimiter(true)) {
            RateLimitDecision decision = failOpen.check("tenant", "request");
            assertThat(decision.outcome()).isEqualTo(RateLimitDecision.Outcome.ALLOWED);
            assertThat(decision.degraded()).isTrue();
        }
    }

    private String tenant(String name) {
        String tenant = name + '-' + UUID.randomUUID();
        tenants.add(tenant);
        return tenant;
    }
}
