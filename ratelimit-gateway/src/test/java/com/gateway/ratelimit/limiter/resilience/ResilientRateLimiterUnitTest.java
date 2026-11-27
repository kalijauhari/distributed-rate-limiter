package com.gateway.ratelimit.limiter.resilience;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.limiter.RateLimiter;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the {@link ResilientRateLimiter} decorator.
 * Uses explicit stub delegates without any mocking frameworks (No Mockito).
 */
@DisplayName("Unit Tests: ResilientRateLimiter Decorator")
class ResilientRateLimiterUnitTest {

    private LocalInMemoryRateLimiter localFallbackLimiter;
    private RateLimiterProperties properties;
    private CircuitBreaker circuitBreaker;
    private SimpleMeterRegistry meterRegistry;
    private StubRateLimiter stubDelegate;
    private ResilientRateLimiter resilientLimiter;

    @BeforeEach
    void setUp() {
        localFallbackLimiter = new LocalInMemoryRateLimiter();
        properties = new RateLimiterProperties();
        properties.setRedisTimeout(Duration.ofMillis(20));
        properties.getFallback().setInstanceCount(1);

        CircuitBreakerConfig cbConfig = CircuitBreakerConfig.custom()
                .slidingWindowSize(20)
                .minimumNumberOfCalls(10)
                .failureRateThreshold(50.0f)
                .slowCallDurationThreshold(Duration.ofMillis(20))
                .waitDurationInOpenState(Duration.ofSeconds(5))
                .permittedNumberOfCallsInHalfOpenState(3)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();

        CircuitBreakerRegistry cbRegistry = CircuitBreakerRegistry.of(cbConfig);
        circuitBreaker = cbRegistry.circuitBreaker("unitTestBreaker");
        meterRegistry = new SimpleMeterRegistry();
        stubDelegate = new StubRateLimiter();

        resilientLimiter = new ResilientRateLimiter(
                stubDelegate,
                localFallbackLimiter,
                circuitBreaker,
                properties,
                Optional.of(meterRegistry)
        );
    }

    @Test
    @DisplayName("Unit: Successful delegate call passes through without fallback")
    void shouldPassThroughSuccessfulDecision() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        stubDelegate.setBehavior(key -> Mono.just(RateLimitDecision.allowed(99, 100)));

        StepVerifier.create(resilientLimiter.tryAcquire("rl:{tenant-1}:t", rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isTrue();
                    assertThat(decision.remaining()).isEqualTo(99);
                    assertThat(decision.degraded()).isFalse();
                })
                .verifyComplete();

        assertThat(stubDelegate.getInvocationCount()).isEqualTo(1);
        assertThat(meterRegistry.find("ratelimit.fallback").counter()).isNull();
    }

    @Test
    @DisplayName("Unit: Denied rate decision (HTTP 429) passes through as onNext without tripping breaker")
    void shouldPassThroughDeniedDecisionWithoutTrippingBreaker() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-1", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        stubDelegate.setBehavior(key -> Mono.just(RateLimitDecision.denied(0, 1000, 100)));

        for (int i = 0; i < 15; i++) {
            StepVerifier.create(resilientLimiter.tryAcquire("rl:{tenant-1}:t", rule, 1))
                    .assertNext(decision -> {
                        assertThat(decision.allowed()).isFalse();
                        assertThat(decision.degraded()).isFalse();
                        assertThat(decision.serviceUnavailable()).isFalse();
                    })
                    .verifyComplete();
        }

        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(circuitBreaker.getMetrics().getFailureRate()).isEqualTo(0.0f);
        assertThat(meterRegistry.find("ratelimit.fallback").counter()).isNull();
    }

    @Test
    @DisplayName("Unit: Timeout triggers fallback and records TimeoutException metric")
    void shouldFallbackOnTimeout() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-timeout", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        // Delay 100ms exceeds 20ms timeout
        stubDelegate.setBehavior(key -> Mono.delay(Duration.ofMillis(100)).map(t -> RateLimitDecision.allowed(50, 100)));

        StepVerifier.create(resilientLimiter.tryAcquire("rl:{tenant-timeout}:t", rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isTrue();
                    assertThat(decision.degraded()).isTrue();
                    assertThat(decision.remaining()).isEqualTo(-1L);
                })
                .verifyComplete();

        assertThat(meterRegistry.find("ratelimit.fallback")
                .tag("strategy", "FAIL_OPEN")
                .tag("error", "TimeoutException")
                .counter().count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Unit: Redis connection & command exceptions trigger fallback")
    void shouldFallbackOnRedisExceptions() {
        RateLimitRule closedRule = RateLimitRule.tokenBucket("tenant-err", 50, 5.0, FallbackStrategy.FAIL_CLOSED);

        // 1. Lettuce RedisConnectionException
        stubDelegate.setBehavior(key -> Mono.error(new RedisConnectionException("Unable to connect to Redis")));
        StepVerifier.create(resilientLimiter.tryAcquire("rl:{tenant-err}:t", closedRule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isFalse();
                    assertThat(decision.serviceUnavailable()).isTrue();
                })
                .verifyComplete();

        // 2. Spring RedisConnectionFailureException
        stubDelegate.setBehavior(key -> Mono.error(new RedisConnectionFailureException("Connection failure")));
        StepVerifier.create(resilientLimiter.tryAcquire("rl:{tenant-err}:t", closedRule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isFalse();
                    assertThat(decision.serviceUnavailable()).isTrue();
                })
                .verifyComplete();

        // 3. IOException
        stubDelegate.setBehavior(key -> Mono.error(new IOException("Broken pipe")));
        StepVerifier.create(resilientLimiter.tryAcquire("rl:{tenant-err}:t", closedRule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isFalse();
                    assertThat(decision.serviceUnavailable()).isTrue();
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("Unit: Delegate throwing IllegalStateException is NOT turned into a fallback and propagates as error")
    void shouldNotFallbackOnIllegalStateExceptionAndPropagateError() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-illegal", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        IllegalStateException expectedError = new IllegalStateException("Internal state corruption");
        stubDelegate.setBehavior(key -> Mono.error(expectedError));

        StepVerifier.create(resilientLimiter.tryAcquire("rl:{tenant-illegal}:t", rule, 1))
                .expectErrorMatches(err -> err instanceof IllegalStateException && "Internal state corruption".equals(err.getMessage()))
                .verify();

        // Metric must NOT be recorded for non-fallback exceptions
        assertThat(meterRegistry.find("ratelimit.fallback").counter()).isNull();
    }

    @Test
    @DisplayName("Unit: Partitioned LOCAL_FALLBACK divides capacity and refill by instanceCount")
    void shouldPartitionLocalFallbackCapacity() {
        properties.getFallback().setInstanceCount(4);
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-partition", 100, 20.0, FallbackStrategy.LOCAL_FALLBACK);
        stubDelegate.setBehavior(key -> Mono.error(new RedisCommandTimeoutException("Command timed out")));

        String key = "rl:{tenant-partition}:t";

        // Local capacity = 100 / 4 = 25
        for (int i = 0; i < 25; i++) {
            final int expectedRemaining = 24 - i;
            StepVerifier.create(resilientLimiter.tryAcquire(key, rule, 1))
                    .assertNext(decision -> {
                        assertThat(decision.allowed()).isTrue();
                        assertThat(decision.remaining()).isEqualTo(expectedRemaining);
                    })
                    .verifyComplete();
        }

        // 26th request exhausted locally
        StepVerifier.create(resilientLimiter.tryAcquire(key, rule, 1))
                .assertNext(decision -> {
                    assertThat(decision.allowed()).isFalse();
                    assertThat(decision.remaining()).isZero();
                })
                .verifyComplete();
    }

    /**
     * Pure Java Stub implementing {@link RateLimiter} without Mockito.
     */
    private static class StubRateLimiter implements RateLimiter {
        private final AtomicInteger invocations = new AtomicInteger(0);
        private Function<String, Mono<RateLimitDecision>> behavior = key -> Mono.just(RateLimitDecision.allowed(10, 10));

        public void setBehavior(Function<String, Mono<RateLimitDecision>> behavior) {
            this.behavior = behavior;
        }

        public int getInvocationCount() {
            return invocations.get();
        }

        @Override
        public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
            invocations.incrementAndGet();
            return behavior.apply(key);
        }
    }
}
