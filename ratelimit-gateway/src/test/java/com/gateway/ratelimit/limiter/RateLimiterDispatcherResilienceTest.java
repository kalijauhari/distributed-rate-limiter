package com.gateway.ratelimit.limiter;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.redis.RedisSlidingWindowRateLimiter;
import com.gateway.ratelimit.limiter.redis.RedisTokenBucketRateLimiter;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimiterDispatcherResilienceTest {

    private LocalInMemoryRateLimiter localInMemoryRateLimiter;
    private RateLimiterProperties properties;
    private CircuitBreaker circuitBreaker;
    private SimpleMeterRegistry meterRegistry;
    private RateLimiterDispatcher dispatcher;

    private Function<RateLimitRule, Mono<RateLimitDecision>> tokenBucketBehavior;
    private final AtomicInteger tokenBucketCallCount = new AtomicInteger(0);

    @BeforeEach
    void setUp() {
        localInMemoryRateLimiter = new LocalInMemoryRateLimiter();
        properties = new RateLimiterProperties();
        properties.setRedisTimeout(Duration.ofMillis(50));

        CircuitBreakerConfig cbConfig = CircuitBreakerConfig.custom()
                .failureRateThreshold(50.0f)
                .minimumNumberOfCalls(5)
                .slidingWindowSize(10)
                .waitDurationInOpenState(Duration.ofSeconds(2))
                .permittedNumberOfCallsInHalfOpenState(2)
                .build();

        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(cbConfig);
        circuitBreaker = registry.circuitBreaker("redisRateLimiter");
        meterRegistry = new SimpleMeterRegistry();
        tokenBucketCallCount.set(0);

        RedisTokenBucketRateLimiter stubTokenBucketLimiter = new RedisTokenBucketRateLimiter() {
            @Override
            public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                tokenBucketCallCount.incrementAndGet();
                if (tokenBucketBehavior != null) {
                    return tokenBucketBehavior.apply(rule);
                }
                return Mono.just(RateLimitDecision.allowed(100, 100));
            }
        };

        RedisSlidingWindowRateLimiter stubSlidingWindowLimiter = new RedisSlidingWindowRateLimiter() {
            @Override
            public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                return Mono.just(RateLimitDecision.allowed(100, 100));
            }
        };

        dispatcher = new RateLimiterDispatcher(
                stubTokenBucketLimiter,
                stubSlidingWindowLimiter,
                localInMemoryRateLimiter,
                circuitBreaker,
                properties,
                Optional.of(meterRegistry)
        );
    }

    @Test
    @DisplayName("Should return decision directly when Redis rate limiter succeeds")
    void shouldReturnDecisionWhenRedisSucceeds() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant1", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        RateLimitDecision expectedDecision = RateLimitDecision.allowed(99, 100);

        tokenBucketBehavior = r -> Mono.just(expectedDecision);

        StepVerifier.create(dispatcher.tryAcquire("rl:{tenant1}:t", rule, 1))
                .expectNext(expectedDecision)
                .verifyComplete();

        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(meterRegistry.find("ratelimit.fallback").counter()).isNull();
        assertThat(tokenBucketCallCount.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should fall back to FAIL_OPEN when Redis times out")
    void shouldFailOpenOnTimeout() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-open", 100, 10.0, FallbackStrategy.FAIL_OPEN);

        // Redis takes longer than configured 50ms timeout
        tokenBucketBehavior = r -> Mono.delay(Duration.ofMillis(200)).map(t -> RateLimitDecision.allowed(50, 100));

        StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-open}:t", rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isTrue();
                    assertThat(decision.degraded()).isTrue();
                    assertThat(decision.remaining()).isEqualTo(-1L);
                    assertThat(decision.limit()).isEqualTo(100);
                })
                .verifyComplete();

        assertThat(meterRegistry.find("ratelimit.fallback").tag("strategy", "FAIL_OPEN").counter().count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Should fall back to FAIL_CLOSED when Redis throws an exception")
    void shouldFailClosedOnError() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-closed", 50, 5.0, FallbackStrategy.FAIL_CLOSED);

        tokenBucketBehavior = r -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis connection refused"));

        StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-closed}:t", rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isFalse();
                    assertThat(decision.serviceUnavailable()).isTrue();
                    assertThat(decision.retryAfterMillis()).isEqualTo(1000L);
                    assertThat(decision.limit()).isEqualTo(50);
                })
                .verifyComplete();

        assertThat(meterRegistry.find("ratelimit.fallback").tag("strategy", "FAIL_CLOSED").counter().count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Should fall back to LOCAL_FALLBACK and enforce local limits when Redis fails")
    void shouldFallBackToLocalInMemoryRateLimiting() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-local", 2, 0.1, FallbackStrategy.LOCAL_FALLBACK);

        tokenBucketBehavior = r -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis cluster unreachable"));

        String key = "rl:{tenant-local}:t";

        // 1st request -> allowed by local limiter (remaining = 1)
        StepVerifier.create(dispatcher.tryAcquire(key, rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isTrue();
                    assertThat(decision.remaining()).isEqualTo(1);
                })
                .verifyComplete();

        // 2nd request -> allowed by local limiter (remaining = 0)
        StepVerifier.create(dispatcher.tryAcquire(key, rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isTrue();
                    assertThat(decision.remaining()).isEqualTo(0);
                })
                .verifyComplete();

        // 3rd request -> denied by local limiter (exhausted)
        StepVerifier.create(dispatcher.tryAcquire(key, rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isFalse();
                    assertThat(decision.remaining()).isZero();
                    assertThat(decision.retryAfterMillis()).isPositive();
                })
                .verifyComplete();

        assertThat(meterRegistry.find("ratelimit.fallback").tag("strategy", "LOCAL_FALLBACK").counter().count()).isEqualTo(3.0);
    }

    @Test
    @DisplayName("Should trip Circuit Breaker to OPEN state after repeated Redis failures and fast-fail")
    void shouldTripCircuitBreakerToOpen() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-cb", 50, 10.0, FallbackStrategy.FAIL_OPEN);

        tokenBucketBehavior = r -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis connection failure"));

        // Execute 5 failed requests to meet minimumNumberOfCalls and trigger 100% failure rate
        for (int i = 0; i < 5; i++) {
            StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-cb}:t", rule, 1))
                    .assertNext(decision -> assertThat(decision.allowed()).isTrue())
                    .verifyComplete();
        }

        // Verify Circuit Breaker is now OPEN
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(tokenBucketCallCount.get()).isEqualTo(5);

        // 6th call: Circuit Breaker is OPEN -> should immediately fall back WITHOUT invoking Redis
        StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-cb}:t", rule, 1))
                .assertNext(decision -> assertThat(decision.allowed()).isTrue())
                .verifyComplete();

        // Ensure tokenBucketRateLimiter was NOT called on the 6th call (fast fallback!)
        assertThat(tokenBucketCallCount.get()).isEqualTo(5);
    }
}
