package com.gateway.ratelimit.limiter;

import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.redis.RedisSlidingWindowRateLimiter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class RedisSlidingWindowRateLimiterTest extends AbstractRedisIntegrationTest {

    @Autowired
    private RedisSlidingWindowRateLimiter rateLimiter;

    @Autowired
    private ReactiveStringRedisTemplate redisTemplate;

    private String testTenant;

    @BeforeEach
    void setUp() {
        testTenant = "tenant-sw-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Test
    @DisplayName("1. Exactly limit allowed in one window, then denied with sensible remaining & retryAfter")
    void shouldAllowExactLimitAndDenyExcess() {
        long limit = 5;
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, limit, Duration.ofSeconds(10), FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":user1";

        // Consume all 5
        for (int i = 0; i < limit; i++) {
            RateLimitDecision decision = rateLimiter.tryAcquire(key, rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
            assertThat(decision.limit()).isEqualTo(limit);
            assertThat(decision.remaining()).isEqualTo(limit - 1 - i);
        }

        // 6th request must be denied
        RateLimitDecision denied = rateLimiter.tryAcquire(key, rule, 1).block();
        assertThat(denied).isNotNull();
        assertThat(denied.allowed()).isFalse();
        assertThat(denied.remaining()).isEqualTo(0);
        assertThat(denied.retryAfterMillis()).isGreaterThan(0).isLessThanOrEqualTo(10000L);
    }

    @Test
    @DisplayName("2. 200 concurrent requests against limit 100 in 60s window: exactly 100 allowed")
    void shouldHandle200ConcurrentRequestsAtomically() {
        long limit = 100;
        int totalRequests = 200;
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, limit, Duration.ofSeconds(60), FallbackStrategy.LOCAL_FALLBACK);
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

        assertThat(allowedCount.get()).isEqualTo((int) limit);
        assertThat(deniedCount.get()).isEqualTo((int) (totalRequests - limit));
    }

    @Test
    @DisplayName("3. Denied requests do not increment cur or consume quota")
    void shouldNotConsumeQuotaOnDeniedRequests() {
        long limit = 3;
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, limit, Duration.ofSeconds(10), FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":deny-check-user";

        for (int i = 0; i < limit; i++) {
            assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isTrue();
        }

        // Attempt 10 denied requests
        for (int i = 0; i < 10; i++) {
            RateLimitDecision denied = rateLimiter.tryAcquire(key, rule, 1).block();
            assertThat(denied.allowed()).isFalse();
        }

        // Check Redis hash directly: cur must remain exactly 3
        String curValue = redisTemplate.opsForHash().get("rl:{" + key + "}:sw", "cur").map(Object::toString).block();
        assertThat(curValue).isEqualTo("3");
    }

    @Test
    @DisplayName("4. Window rotation: quota available after 1 window; prev cleared after 2+ windows")
    void shouldRotateWindowsProperly() throws InterruptedException {
        long limit = 4;
        Duration window = Duration.ofMillis(300);
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, limit, window, FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":rotation-user";

        // Exhaust current window
        for (int i = 0; i < limit; i++) {
            assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isTrue();
        }
        assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isFalse();

        // Sleep > 2 full windows (700 ms) so both prev and cur clear
        Thread.sleep(700);

        // Entire limit of 4 should be available again
        for (int i = 0; i < limit; i++) {
            RateLimitDecision decision = rateLimiter.tryAcquire(key, rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
        }
    }

    @Test
    @DisplayName("5. Boundary-burst test: prevents 2x burst across window boundary")
    void shouldMitigateBoundaryBurst() throws InterruptedException {
        long limit = 20;
        long windowMs = 2000; // 2 seconds
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, limit, Duration.ofMillis(windowMs), FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":boundary-burst-user";

        // Read Redis server time to align
        Long redisTimeMs = redisTemplate.getConnectionFactory()
                .getReactiveConnection()
                .serverCommands()
                .time()
                .block();
        assertThat(redisTimeMs).isNotNull();

        long timeIntoCurrentWindow = redisTimeMs % windowMs;
        long timeUntilBoundary = windowMs - timeIntoCurrentWindow;

        // If we are already too close to boundary (< 300ms), wait for next window to start cleanly
        if (timeUntilBoundary < 300) {
            Thread.sleep(timeUntilBoundary + 100);
            redisTimeMs = redisTemplate.getConnectionFactory().getReactiveConnection().serverCommands().time().block();
            timeIntoCurrentWindow = redisTimeMs % windowMs;
            timeUntilBoundary = windowMs - timeIntoCurrentWindow;
        }

        // Sleep until ~150 ms before the window boundary
        if (timeUntilBoundary > 150) {
            Thread.sleep(timeUntilBoundary - 150);
        }

        // Burst full limit in window W1
        int w1Allowed = 0;
        for (int i = 0; i < limit; i++) {
            if (rateLimiter.tryAcquire(key, rule, 1).block().allowed()) {
                w1Allowed++;
            }
        }
        assertThat(w1Allowed).isEqualTo((int) limit);

        // Sleep past the boundary by ~150 ms into window W2 (elapsed fraction in W2 is ~150ms / 2000ms = 0.075)
        // Previous window weight (1 - 0.075) = ~0.925 -> estimate from prev is 20 * 0.925 = 18.5
        // Remaining capacity in W2 is roughly 20 - 18.5 = 1.5 tokens
        Thread.sleep(300);

        // Attempt another burst of 'limit' requests in window W2
        int w2Allowed = 0;
        for (int i = 0; i < limit; i++) {
            if (rateLimiter.tryAcquire(key, rule, 1).block().allowed()) {
                w2Allowed++;
            }
        }

        // Fixed-window counter would have allowed 20 + 20 = 40 (2x limit).
        // Sliding window weighted counter restricts W2 allowed to <= 15% of limit (<= 3 allowed on limit 20).
        assertThat(w2Allowed).isLessThanOrEqualTo(3);
        int totalAllowed = w1Allowed + w2Allowed;
        assertThat(totalAllowed).isLessThanOrEqualTo((int) (limit * 1.15));
    }

    @Test
    @DisplayName("6. Weighted estimate: previous window count reduces available quota proportionally")
    void shouldWeightPreviousWindowAccurately() throws InterruptedException {
        long limit = 10;
        long windowMs = 2000; // 2s window for stable test timing
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, limit, Duration.ofMillis(windowMs), FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":weighted-user";

        // Align with Redis window start
        Long redisTimeMs = redisTemplate.getConnectionFactory().getReactiveConnection().serverCommands().time().block();
        assertThat(redisTimeMs).isNotNull();
        long intoWindow = redisTimeMs % windowMs;
        if (intoWindow > 100) {
            Thread.sleep(windowMs - intoWindow + 20);
        }

        // Send full limit (10) at start of Window 1
        for (int i = 0; i < limit; i++) {
            assertThat(rateLimiter.tryAcquire(key, rule, 1).block().allowed()).isTrue();
        }

        // Sleep to reach roughly 25% into Window 2 (1.25 windows = 2500ms)
        // elapsed in W2 ~ 500ms -> f = 500/2000 = 0.25 -> (1 - f) = 0.75
        // prev weight = 10 * 0.75 = 7.5 -> allowed quota is ~2.5 (2 or 3)
        Thread.sleep(2500);

        int allowedInWindow2 = 0;
        for (int i = 0; i < limit; i++) {
            if (rateLimiter.tryAcquire(key, rule, 1).block().allowed()) {
                allowedInWindow2++;
            }
        }

        // Verify previous window count reduced available quota proportionally (allowing 2-4 instead of full 10)
        assertThat(allowedInWindow2).isBetween(2, 5);
    }

    @Test
    @DisplayName("7. TTL is set, identities are isolated, and survives SCRIPT FLUSH")
    void shouldVerifyTtlIsolationAndScriptFlush() {
        long limit = 5;
        Duration window = Duration.ofSeconds(2);
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, limit, window, FallbackStrategy.LOCAL_FALLBACK);
        String keyA = testTenant + ":userA";
        String keyB = testTenant + ":userB";

        // Acquire on keyA
        rateLimiter.tryAcquire(keyA, rule, 1).block();

        // Check TTL is ~2x window (4 seconds = 4000ms)
        Duration expire = redisTemplate.getExpire("rl:{" + keyA + "}:sw").block();
        assertThat(expire).isNotNull();
        assertThat(expire.toMillis()).isGreaterThan(2000L).isLessThanOrEqualTo(4000L);

        // Exhaust keyA
        for (int i = 0; i < 4; i++) {
            rateLimiter.tryAcquire(keyA, rule, 1).block();
        }
        assertThat(rateLimiter.tryAcquire(keyA, rule, 1).block().allowed()).isFalse();

        // keyB remains untouched
        assertThat(rateLimiter.tryAcquire(keyB, rule, 1).block().allowed()).isTrue();

        // Flush scripts
        redisTemplate.getConnectionFactory()
                .getReactiveConnection()
                .scriptingCommands()
                .scriptFlush()
                .block();

        // Subsequent call on keyB succeeds via EVALSHA fallback
        assertThat(rateLimiter.tryAcquire(keyB, rule, 1).block().allowed()).isTrue();
    }

    @Test
    @DisplayName("8. permits > limit is denied without error")
    void shouldDenyPermitsGreaterThanLimit() {
        RateLimitRule rule = RateLimitRule.slidingWindow(testTenant, 10, Duration.ofSeconds(5), FallbackStrategy.LOCAL_FALLBACK);
        String key = testTenant + ":overflow-user";

        RateLimitDecision decision = rateLimiter.tryAcquire(key, rule, 20).block();
        assertThat(decision).isNotNull();
        assertThat(decision.allowed()).isFalse();
        assertThat(decision.retryAfterMillis()).isEqualTo(5000L);
    }
}
