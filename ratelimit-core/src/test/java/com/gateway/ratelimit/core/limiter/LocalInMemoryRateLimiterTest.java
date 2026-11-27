package com.gateway.ratelimit.core.limiter;

import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LocalInMemoryRateLimiterTest {

    private MutableClock clock;
    private LocalInMemoryRateLimiter limiter;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        limiter = new LocalInMemoryRateLimiter(clock);
    }

    @Test
    @DisplayName("1. Burst up to capacity, then deny subsequent requests")
    void shouldBurstUpToCapacityAndDenyExcess() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 5, 1.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = "rl:tenant-1:user-1";

        // Consume 5 tokens
        for (int i = 0; i < 5; i++) {
            StepVerifier.create(limiter.tryAcquire(key, rule, 1))
                    .assertNext(decision -> {
                        assertThat(decision.allowed()).isTrue();
                        assertThat(decision.limit()).isEqualTo(5);
                    })
                    .verifyComplete();
        }

        // 6th token should be denied
        StepVerifier.create(limiter.tryAcquire(key, rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isFalse();
                    assertThat(decision.remaining()).isEqualTo(0);
                    assertThat(decision.retryAfterMillis()).isGreaterThan(0);
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("2. Refill tokens over time using controllable fake clock")
    void shouldRefillOverTime() {
        // Capacity: 10 tokens, Refill: 2 tokens per second (1 token every 500ms)
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 10, 2.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = "rl:tenant-1:user-2";

        // Exhaust all 10 tokens
        for (int i = 0; i < 10; i++) {
            RateLimitDecision decision = limiter.tryAcquire(key, rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
        }

        // Immediately denied
        RateLimitDecision deniedDecision = limiter.tryAcquire(key, rule, 1).block();
        assertThat(deniedDecision).isNotNull();
        assertThat(deniedDecision.allowed()).isFalse();

        // Advance clock by 1.5 seconds -> should refill 3 tokens (2 tokens/sec * 1.5s = 3.0)
        clock.advance(Duration.ofMillis(1500));

        // First 3 should succeed
        for (int i = 0; i < 3; i++) {
            RateLimitDecision decision = limiter.tryAcquire(key, rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
        }

        // 4th request should be denied
        RateLimitDecision nextDenied = limiter.tryAcquire(key, rule, 1).block();
        assertThat(nextDenied).isNotNull();
        assertThat(nextDenied.allowed()).isFalse();
    }

    @Test
    @DisplayName("3. Never exceeds bucket capacity even after a very long idle period")
    void shouldNeverExceedCapacityAfterLongIdle() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 5, 2.0, FallbackStrategy.LOCAL_FALLBACK);
        String key = "rl:tenant-1:user-3";

        // Drain 3 tokens
        for (int i = 0; i < 3; i++) {
            limiter.tryAcquire(key, rule, 1).block();
        }

        // Advance time by 10 days
        clock.advance(Duration.ofDays(10));

        // Should allow only up to capacity (5 tokens)
        for (int i = 0; i < 5; i++) {
            RateLimitDecision decision = limiter.tryAcquire(key, rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
        }

        // 6th request must be denied
        RateLimitDecision denied = limiter.tryAcquire(key, rule, 1).block();
        assertThat(denied).isNotNull();
        assertThat(denied.allowed()).isFalse();
    }

    @Test
    @DisplayName("4. 100 threads hammering one key concurrently: allowed count equals capacity exactly")
    void shouldEnsureExactCapacityUnderHighConcurrency() throws InterruptedException {
        int capacity = 25;
        int totalThreads = 100;
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", capacity, 0.0001, FallbackStrategy.LOCAL_FALLBACK);
        String key = "rl:tenant-1:hot-key";

        ExecutorService executor = Executors.newFixedThreadPool(totalThreads);
        CountDownLatch readyLatch = new CountDownLatch(totalThreads);
        CountDownLatch startLatch = new CountDownLatch(1);

        AtomicInteger allowedCount = new AtomicInteger(0);
        AtomicInteger deniedCount = new AtomicInteger(0);
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < totalThreads; i++) {
            futures.add(executor.submit(() -> {
                readyLatch.countDown();
                try {
                    startLatch.await();
                    RateLimitDecision decision = limiter.tryAcquire(key, rule, 1).block();
                    if (decision != null && decision.allowed()) {
                        allowedCount.incrementAndGet();
                    } else {
                        deniedCount.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }

        readyLatch.await();
        startLatch.countDown();

        for (Future<?> f : futures) {
            try {
                f.get();
            } catch (Exception ignored) {
            }
        }
        executor.shutdown();

        assertThat(allowedCount.get()).isEqualTo(capacity);
        assertThat(deniedCount.get()).isEqualTo(totalThreads - capacity);
    }

    @Test
    @DisplayName("5. Different keys are strictly isolated")
    void shouldIsolateDifferentKeys() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 2, 0.1, FallbackStrategy.LOCAL_FALLBACK);
        String keyA = "rl:tenant-1:key-A";
        String keyB = "rl:tenant-1:key-B";

        // Exhaust keyA
        assertThat(limiter.tryAcquire(keyA, rule, 1).block().allowed()).isTrue();
        assertThat(limiter.tryAcquire(keyA, rule, 1).block().allowed()).isTrue();
        assertThat(limiter.tryAcquire(keyA, rule, 1).block().allowed()).isFalse();

        // keyB should still have full capacity
        assertThat(limiter.tryAcquire(keyB, rule, 1).block().allowed()).isTrue();
        assertThat(limiter.tryAcquire(keyB, rule, 1).block().allowed()).isTrue();
        assertThat(limiter.tryAcquire(keyB, rule, 1).block().allowed()).isFalse();
    }

    @Test
    @DisplayName("6. Idle keys are evicted after expireAfterAccess")
    void shouldEvictIdleKeysAfterExpiration() {
        Duration expireDuration = Duration.ofMinutes(5);
        LocalInMemoryRateLimiter customLimiter = new LocalInMemoryRateLimiter(clock, 100, expireDuration);
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 10, 1.0, FallbackStrategy.LOCAL_FALLBACK);

        String idleKey = "rl:tenant-1:idle-user";
        customLimiter.tryAcquire(idleKey, rule, 1).block();
        assertThat(customLimiter.estimatedSize()).isGreaterThanOrEqualTo(1);

        // Advance clock past expiration
        clock.advance(Duration.ofMinutes(6));
        customLimiter.cleanUp();

        assertThat(customLimiter.estimatedSize()).isEqualTo(0);
    }

    @Test
    @DisplayName("7. Invalid inputs throw IllegalArgumentException or NullPointerException")
    void shouldValidateInputs() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 10, 1.0, FallbackStrategy.LOCAL_FALLBACK);

        assertThatThrownBy(() -> limiter.tryAcquire(null, rule, 1))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("key must not be null");

        assertThatThrownBy(() -> limiter.tryAcquire("key", null, 1))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("rule must not be null");

        assertThatThrownBy(() -> limiter.tryAcquire("key", rule, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("permits must be > 0");
    }


@Test
@DisplayName("8. tryAcquire is lazy: nothing is consumed until subscribed")
void shouldBeLazyUntilSubscribed() {
    RateLimitRule rule = RateLimitRule.tokenBucket("t", 1, 0.0001, FallbackStrategy.LOCAL_FALLBACK);
    String key = "rl:t:lazy";
    limiter.tryAcquire(key, rule, 1);   // never subscribed
    limiter.tryAcquire(key, rule, 1);   // never subscribed
    assertThat(limiter.tryAcquire(key, rule, 1).block().allowed()).isTrue();
}

@Test
@DisplayName("9. permits greater than capacity is denied with a finite retryAfter")
void shouldDenyPermitsAboveCapacity() {
    RateLimitRule rule = RateLimitRule.tokenBucket("t", 5, 1.0, FallbackStrategy.LOCAL_FALLBACK);
    String key = "rl:t:big";
    RateLimitDecision d = limiter.tryAcquire(key, rule, 6).block();
    assertThat(d.allowed()).isFalse();
    assertThat(d.retryAfterMillis()).isGreaterThanOrEqualTo(0).isLessThan(Long.MAX_VALUE);
    // the denial must not have consumed anything
    assertThat(limiter.tryAcquire(key, rule, 5).block().allowed()).isTrue();
}

@Test
@DisplayName("10. retryAfterMillis is rounded up and exact")
void shouldComputeRetryAfter() {
    RateLimitRule rule = RateLimitRule.tokenBucket("t", 1, 2.0, FallbackStrategy.LOCAL_FALLBACK);
    String key = "rl:t:retry";
    limiter.tryAcquire(key, rule, 1).block();
    RateLimitDecision d = limiter.tryAcquire(key, rule, 1).block();
    assertThat(d.allowed()).isFalse();
    assertThat(d.retryAfterMillis()).isEqualTo(500);   // 1 token at 2 tokens/s
}

@Test
@DisplayName("11. remaining decrements on allowed decisions")
void shouldReportRemaining() {
    RateLimitRule rule = RateLimitRule.tokenBucket("t", 5, 0.0001, FallbackStrategy.LOCAL_FALLBACK);
    String key = "rl:t:remaining";
    assertThat(limiter.tryAcquire(key, rule, 1).block().remaining()).isEqualTo(4);
    assertThat(limiter.tryAcquire(key, rule, 1).block().remaining()).isEqualTo(3);
}    

    /**
     * Controllable Clock implementation for deterministic time testing.
     */
    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> currentInstant;
        private final ZoneId zone;

        MutableClock(Instant initialInstant) {
            this.currentInstant = new AtomicReference<>(initialInstant);
            this.zone = ZoneId.of("UTC");
        }

        void advance(Duration duration) {
            currentInstant.updateAndGet(instant -> instant.plus(duration));
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return currentInstant.get();
        }
    }
}
