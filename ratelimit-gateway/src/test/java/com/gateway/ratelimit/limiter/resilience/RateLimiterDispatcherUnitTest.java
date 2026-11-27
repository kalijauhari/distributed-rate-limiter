package com.gateway.ratelimit.limiter.resilience;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.limiter.RateLimiter;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.RateLimiterDispatcher;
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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link RateLimiterDispatcher} routing and algorithm delegation.
 * Uses explicit subclass stubs without Mockito.
 */
@DisplayName("Unit Tests: RateLimiterDispatcher")
class RateLimiterDispatcherUnitTest {

    private AtomicInteger tbInvocations;
    private AtomicInteger swInvocations;
    private RateLimiterDispatcher dispatcher;

    @BeforeEach
    void setUp() {
        tbInvocations = new AtomicInteger(0);
        swInvocations = new AtomicInteger(0);

        RateLimiterProperties properties = new RateLimiterProperties();
        properties.setRedisTimeout(Duration.ofMillis(20));

        CircuitBreaker circuitBreaker = CircuitBreakerRegistry.of(CircuitBreakerConfig.ofDefaults()).circuitBreaker("dispatcherTest");
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        LocalInMemoryRateLimiter localLimiter = new LocalInMemoryRateLimiter();

        RedisTokenBucketRateLimiter tokenBucketStub = new RedisTokenBucketRateLimiter() {
            @Override
            public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                tbInvocations.incrementAndGet();
                return Mono.just(RateLimitDecision.allowed(10, 10));
            }
        };

        RedisSlidingWindowRateLimiter slidingWindowStub = new RedisSlidingWindowRateLimiter() {
            @Override
            public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                swInvocations.incrementAndGet();
                return Mono.just(RateLimitDecision.allowed(20, 20));
            }
        };

        dispatcher = new RateLimiterDispatcher(
                tokenBucketStub,
                slidingWindowStub,
                localLimiter,
                circuitBreaker,
                properties,
                Optional.of(meterRegistry)
        );
    }

    @Test
    @DisplayName("Unit: Token bucket rule routes to token bucket limiter")
    void shouldRouteToTokenBucket() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-tb", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-tb}:t", rule, 1))
                .assertNext(decision -> assertThat(decision.remaining()).isEqualTo(10))
                .verifyComplete();

        assertThat(tbInvocations.get()).isEqualTo(1);
        assertThat(swInvocations.get()).isZero();
    }

    @Test
    @DisplayName("Unit: Sliding window rule routes to sliding window limiter")
    void shouldRouteToSlidingWindow() {
        RateLimitRule rule = RateLimitRule.slidingWindow("tenant-sw", 100, Duration.ofSeconds(60), FallbackStrategy.FAIL_OPEN);
        StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-sw}:t", rule, 1))
                .assertNext(decision -> assertThat(decision.remaining()).isEqualTo(20))
                .verifyComplete();

        assertThat(swInvocations.get()).isEqualTo(1);
        assertThat(tbInvocations.get()).isZero();
    }
}
