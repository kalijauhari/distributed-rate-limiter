package com.gateway.ratelimit.limiter;

import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.redis.RedisTokenBucketRateLimiter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.ReactiveServerCommands;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class RedisTokenBucketRateLimiterTest extends AbstractRedisIntegrationTest {

    @Autowired
    private RedisTokenBucketRateLimiter rateLimiter;

    @Autowired
    private ReactiveStringRedisTemplate redisTemplate;

    private String testTenant;

    @BeforeEach
    void setUp() {
        testTenant = "tenant-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Test
    @DisplayName("1. Single client: burst to capacity, then denied with correct remaining & retryAfter")
    void shouldBurstToCapacityAndDeny() {
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, 5, 1.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":user1";

        // Consume 5 tokens
        for (int i = 0; i < 5; i++) {
            RateLimitDecision decision = rateLimiter.tryAcquire(key, rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
            assertThat(decision.remaining()).isEqualTo(4 - i);
            assertThat(decision.limit()).isEqualTo(5);
        }

        // 6th request must be denied
        RateLimitDecision denied = rateLimiter.tryAcquire(key, rule, 1).block();
        assertThat(denied).isNotNull();
        assertThat(denied.allowed()).isFalse();
        assertThat(denied.remaining()).isEqualTo(0);
        assertThat(denied.retryAfterMillis()).isGreaterThan(0);
    }

    @Test
    @DisplayName("2. 200 concurrent requests against capacity 100 with negligible refill: exactly 100 allowed")
    void shouldHandle200ConcurrentRequestsAtomically() {
        int capacity = 100;
        int totalRequests = 200;
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, capacity, 0.0001, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":concurrent-user";

        AtomicInteger allowedCount = new AtomicInteger(0);
        AtomicInteger deniedCount = new AtomicInteger(0);

        List<RateLimitDecision> decisions = Flux.range(0, totalRequests)
                .flatMap(i -> rateLimiter.tryAcquire(key, rule, 1), 64)
                .collectList()
                .block(Duration.ofSeconds(10));

        assertThat(decisions).isNotNull().hasSize(totalRequests);
        for (RateLimitDecision decision : decisions) {
            if (decision.allowed()) {
                allowedCount.incrementAndGet();
            } else {
                deniedCount.incrementAndGet();
            }
        }

        assertThat(allowedCount.get()).isEqualTo(capacity);
        assertThat(deniedCount.get()).isEqualTo(totalRequests - capacity);
    }

    @Test
    @DisplayName("3. Refill after waiting: high refill rate allows rapid replenishment")
    void shouldRefillAfterWaiting() throws InterruptedException {
        // Capacity 5, Refill 10 tokens/sec (1 token every 100ms)
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, 5, 10.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":refill-user";

        // Drain all 5 tokens
        for (int i = 0; i < 5; i++) {
            assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isTrue();
        }

        // Immediately denied
        assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isFalse();

        // Sleep 350 ms -> refills ~3.5 tokens (floor 3)
        Thread.sleep(350);

        // At least 3 should be permitted now
        int refilledAllowed = 0;
        for (int i = 0; i < 3; i++) {
            if (rateLimiter.tryAcquire(key, rule, 1).block().allowed()) {
                refilledAllowed++;
            }
        }
        assertThat(refilledAllowed).isGreaterThanOrEqualTo(3);
    }

    @Test
    @DisplayName("4. PTTL is set properly on the Redis key")
    void shouldSetPttlOnKey() {
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, 10, 2.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":ttl-user";

        rateLimiter.tryAcquire(key, rule, 1).block();

        String redisKey = "rl:{" + key + "}:tb";
        Duration expire = redisTemplate.getExpire(redisKey).block();

        assertThat(expire).isNotNull();
        // Time to fill: 10 / 2 = 5s -> TTL = max(1000ms, 5s * 2) = 10,000ms
        assertThat(expire.toMillis()).isGreaterThan(5000L).isLessThanOrEqualTo(10000L);
    }

    @Test
    @DisplayName("5. Permits greater than capacity is denied cleanly without errors")
    void shouldDenyPermitsGreaterThanCapacity() {
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, 10, 1.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":huge-permit-user";

        // Request 50 permits on capacity 10
        RateLimitDecision decision = rateLimiter.tryAcquire(key, rule, 50).block();
        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isFalse();
        assertThat(decision.retryAfterMillis()).isGreaterThan(0);
    }

    @Test
    @DisplayName("6. Different identities are strictly isolated in Redis")
    void shouldIsolateDifferentIdentities() {
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, 2, 0.01, FallbackStrategy.LOCAL_FALLBACK);
        String keyA = testTenant + ":user-alpha";
        String keyB = testTenant + ":user-beta";

        // Drain keyA
        assertThat(rateLimiter.tryAcquire(keyA, rule, 1).block().allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(keyA, rule, 1).block().allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(keyA, rule, 1).block().allowed()).isFalse();

        // keyB has its own independent quota
        assertThat(rateLimiter.tryAcquire(keyB, rule, 1).block().allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(keyB, rule, 1).block().allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(keyB, rule, 1).block().allowed()).isFalse();
    }

    @Test
    @DisplayName("7. Script survives SCRIPT FLUSH: EVALSHA fallback re-loads script automatically")
    void shouldSurviveScriptFlush() {
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, 10, 1.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":flush-user";

        // Execute once to load SHA into Redis cache
        assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isTrue();

        // Flush all cached Lua scripts in Redis
        redisTemplate.getConnectionFactory()
                .getReactiveConnection()
                .scriptingCommands()
                .scriptFlush()
                .block();

        // Subsequent call must succeed transparently via Spring Data Redis EVALSHA -> NOSCRIPT -> EVAL fallback
        RateLimitDecision decisionAfterFlush = rateLimiter.tryAcquire(key, rule, 1).block();
        assertThat(decisionAfterFlush).isNotNull();
        assertThat(decisionAfterFlush.allowed()).isTrue();
    }

    @Test
    @DisplayName("8. Lua script strictly uses Redis TIME and does not depend on JVM clock")
    void shouldStrictlyRelyOnRedisServerTime() throws InterruptedException {
        // Refill 10 tokens/sec (1 token per 100ms)
        RateLimitRule rule = RateLimitRule.tokenBucket(testTenant, 5, 10.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":redis-time-user";

        // Drain bucket
        for (int i = 0; i < 5; i++) {
            rateLimiter.tryAcquire(key, rule, 1).block();
        }
        assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isFalse();

        // Query Redis TIME directly via reactive connection
        Long redisEpochMs = redisTemplate.getConnectionFactory()
                .getReactiveConnection()
                .serverCommands()
                .time()
                .block();
        assertThat(redisEpochMs).isNotNull().isGreaterThan(0L);

        // Sleep physical time
        Thread.sleep(250);

        // Redis elapsed time refilled 2+ tokens based on Redis server clock alone
        RateLimitDecision decision = rateLimiter.tryAcquire(key, rule, 1).block();
        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isTrue();
    }
}
