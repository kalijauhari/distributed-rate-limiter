package com.gateway.ratelimit.limiter;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.limiter.RateLimiter;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.filter.DistributedRateLimitGatewayFilterFactory;
import com.gateway.ratelimit.filter.RateLimitResponseHandler;
import com.gateway.ratelimit.filter.RequestContextResolver;
import com.gateway.ratelimit.limiter.redis.RedisSlidingWindowRateLimiter;
import com.gateway.ratelimit.limiter.redis.RedisTokenBucketRateLimiter;
import com.gateway.ratelimit.limiter.resilience.ResilientRateLimiter;
import com.gateway.ratelimit.policy.PolicyCache;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Comprehensive Chaos & Resilience test suite verifying requirements a through h:
 * <ul>
 *   <li>a. Healthy Redis: no fallback, identical to plain limiter.</li>
 *   <li>b. Latency toxic above timeout: falls back per strategy, circuit opens.</li>
 *   <li>c. Redis stop/disconnect mid-test: all 3 strategies behave correctly (FAIL_OPEN, FAIL_CLOSED, LOCAL_FALLBACK).</li>
 *   <li>d. While OPEN, Redis is not contacted and latency stays low.</li>
 *   <li>e. Restart Redis: circuit goes HALF_OPEN then CLOSED, exact enforcement resumes.</li>
 *   <li>f. 100% denial rate (normal 429s) never opens the circuit.</li>
 *   <li>g. Two tenants with different strategies behave differently during the same outage.</li>
 *   <li>h. instance-count: 4 with capacity 100 admits ~25 locally.</li>
 * </ul>
 */
class ResilienceScenarioTest {

    private LocalInMemoryRateLimiter localFallbackLimiter;
    private RateLimiterProperties properties;
    private CircuitBreaker circuitBreaker;
    private SimpleMeterRegistry meterRegistry;
    private PolicyCache policyCache;
    private RequestContextResolver contextResolver;
    private RateLimitResponseHandler responseHandler;

    private AtomicInteger redisDelegateInvocations;
    private BiFunction<String, RateLimitRule, Mono<RateLimitDecision>> redisBehavior;
    private RateLimiterDispatcher dispatcher;
    private DistributedRateLimitGatewayFilterFactory filterFactory;

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(ResilienceScenarioTest.class);

    @BeforeEach
    void setUp() {
        localFallbackLimiter = new LocalInMemoryRateLimiter();
        properties = new RateLimiterProperties();
        // Production Defaults: 20ms SLA timeout, instance count 1
        properties.setRedisTimeout(Duration.ofMillis(20));
        properties.getFallback().setInstanceCount(1);

        // Production Breaker Configuration from spec
        properties.getCircuitBreaker().setSlidingWindowSize(20);
        properties.getCircuitBreaker().setMinimumNumberOfCalls(10);
        properties.getCircuitBreaker().setFailureRateThreshold(50.0f);
        properties.getCircuitBreaker().setSlowCallDurationThreshold(Duration.ofMillis(20));
        properties.getCircuitBreaker().setWaitDurationInOpenState(Duration.ofMillis(200));
        properties.getCircuitBreaker().setPermittedNumberOfCallsInHalfOpenState(3);
        properties.getCircuitBreaker().setAutomaticTransitionFromOpenToHalfOpenEnabled(true);

        log.info("=== Production Defaults Configured in Chaos Suite ===");
        log.info("redisTimeout: {}", properties.getRedisTimeout());
        log.info("slidingWindowSize: {}", properties.getCircuitBreaker().getSlidingWindowSize());
        log.info("minimumNumberOfCalls: {}", properties.getCircuitBreaker().getMinimumNumberOfCalls());
        log.info("failureRateThreshold: {}%", properties.getCircuitBreaker().getFailureRateThreshold());
        log.info("slowCallDurationThreshold: {}", properties.getCircuitBreaker().getSlowCallDurationThreshold());
        log.info("waitDurationInOpenState: {}", properties.getCircuitBreaker().getWaitDurationInOpenState());
        log.info("permittedNumberOfCallsInHalfOpenState: {}", properties.getCircuitBreaker().getPermittedNumberOfCallsInHalfOpenState());
        log.info("automaticTransitionFromOpenToHalfOpenEnabled: {}", properties.getCircuitBreaker().isAutomaticTransitionFromOpenToHalfOpenEnabled());
        log.info("=====================================================");

        CircuitBreakerConfig cbConfig = CircuitBreakerConfig.custom()
                .slidingWindowSize(properties.getCircuitBreaker().getSlidingWindowSize())
                .minimumNumberOfCalls(properties.getCircuitBreaker().getMinimumNumberOfCalls())
                .failureRateThreshold(properties.getCircuitBreaker().getFailureRateThreshold())
                .slowCallDurationThreshold(properties.getCircuitBreaker().getSlowCallDurationThreshold())
                .waitDurationInOpenState(properties.getCircuitBreaker().getWaitDurationInOpenState())
                .permittedNumberOfCallsInHalfOpenState(properties.getCircuitBreaker().getPermittedNumberOfCallsInHalfOpenState())
                .automaticTransitionFromOpenToHalfOpenEnabled(properties.getCircuitBreaker().isAutomaticTransitionFromOpenToHalfOpenEnabled())
                .build();

        CircuitBreakerRegistry cbRegistry = CircuitBreakerRegistry.of(cbConfig);
        circuitBreaker = cbRegistry.circuitBreaker("redisLimiterChaosTest");
        meterRegistry = new SimpleMeterRegistry();
        redisDelegateInvocations = new AtomicInteger(0);

        RedisTokenBucketRateLimiter stubTokenBucket = new RedisTokenBucketRateLimiter() {
            @Override
            public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                redisDelegateInvocations.incrementAndGet();
                if (redisBehavior != null) {
                    return redisBehavior.apply(key, rule);
                }
                return Mono.just(RateLimitDecision.allowed(100, 100));
            }
        };

        RedisSlidingWindowRateLimiter stubSlidingWindow = new RedisSlidingWindowRateLimiter() {
            @Override
            public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                redisDelegateInvocations.incrementAndGet();
                if (redisBehavior != null) {
                    return redisBehavior.apply(key, rule);
                }
                return Mono.just(RateLimitDecision.allowed(100, 100));
            }
        };

        dispatcher = new RateLimiterDispatcher(
                stubTokenBucket,
                stubSlidingWindow,
                localFallbackLimiter,
                circuitBreaker,
                properties,
                Optional.of(meterRegistry)
        );

        policyCache = new PolicyCache(properties);
        contextResolver = new RequestContextResolver(properties);
        responseHandler = new RateLimitResponseHandler();

        filterFactory = new DistributedRateLimitGatewayFilterFactory(
                dispatcher,
                policyCache,
                contextResolver,
                responseHandler
        );
    }

    @Test
    @DisplayName("a. Healthy Redis: no fallback, identical to plain limiter")
    void testA_HealthyRedis_NoFallback() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-a", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        RateLimitDecision plainDecision = RateLimitDecision.allowed(99, 100);
        redisBehavior = (k, r) -> Mono.just(plainDecision);

        StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-a}:t", rule, 1))
                .expectNext(plainDecision)
                .verifyComplete();

        assertThat(redisDelegateInvocations.get()).isEqualTo(1);
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(meterRegistry.find("ratelimit.fallback").counter()).isNull();
    }

    @Test
    @DisplayName("b. Latency toxic above timeout: falls back per strategy, circuit opens")
    void testB_LatencyAboveTimeout_FallsBackAndOpensCircuit() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-b", 50, 5.0, FallbackStrategy.FAIL_OPEN);

        // Redis latency takes 100ms (well above 20ms timeout)
        redisBehavior = (k, r) -> Mono.delay(Duration.ofMillis(100))
                .map(t -> RateLimitDecision.allowed(40, 50));

        // Execute 10 slow requests to meet minimumNumberOfCalls (10)
        for (int i = 0; i < 10; i++) {
            StepVerifier.create(dispatcher.tryAcquire("rl:{tenant-b}:t", rule, 1))
                    .assertNext(decision -> {
                        assertThat(decision.allowed()).isTrue();
                        assertThat(decision.degraded()).isTrue();
                        assertThat(decision.remaining()).isEqualTo(-1L);
                    })
                    .verifyComplete();
        }

        // Circuit breaker should have transitioned to OPEN
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(meterRegistry.find("ratelimit.fallback")
                .tag("strategy", "FAIL_OPEN")
                .tag("error", "TimeoutException")
                .counter().count()).isEqualTo(10.0);
    }

    @Test
    @DisplayName("c. Redis stop/disconnect mid-test: all 3 strategies behave correctly")
    void testC_RedisDisconnect_AllThreeStrategies() {
        // Redis throws RedisConnectionException simulating crash / disconnect
        redisBehavior = (k, r) -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis connection refused"));

        // 1. FAIL_OPEN strategy: allows request with degraded header and omitted remaining
        RateLimitRule openRule = RateLimitRule.tokenBucket("tenant-c-open", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        policyCache.put("tenant-c-open", openRule);

        MockServerHttpRequest reqOpen = MockServerHttpRequest.get("/api/test")
                .header("X-Tenant-Id", "tenant-c-open")
                .header("X-API-Key", "user-open")
                .build();
        MockServerWebExchange exOpen = MockServerWebExchange.from(reqOpen);
        AtomicBoolean openChainInvoked = new AtomicBoolean(false);

        StepVerifier.create(filterFactory.apply(new DistributedRateLimitGatewayFilterFactory.Config())
                .filter(exOpen, ex -> {
                    openChainInvoked.set(true);
                    return Mono.empty();
                })).verifyComplete();

        assertThat(openChainInvoked.get()).isTrue();
        assertThat(exOpen.getResponse().getHeaders().getFirst("X-RateLimit-Degraded")).isEqualTo("true");
        assertThat(exOpen.getResponse().getHeaders().getFirst("X-RateLimit-Remaining")).isNull();

        // 2. FAIL_CLOSED strategy: returns 503 Service Unavailable + Retry-After + JSON body
        RateLimitRule closedRule = RateLimitRule.tokenBucket("tenant-c-closed", 100, 10.0, FallbackStrategy.FAIL_CLOSED);
        policyCache.put("tenant-c-closed", closedRule);

        MockServerHttpRequest reqClosed = MockServerHttpRequest.get("/api/test")
                .header("X-Tenant-Id", "tenant-c-closed")
                .header("X-API-Key", "user-closed")
                .build();
        MockServerWebExchange exClosed = MockServerWebExchange.from(reqClosed);
        AtomicBoolean closedChainInvoked = new AtomicBoolean(false);

        StepVerifier.create(filterFactory.apply(new DistributedRateLimitGatewayFilterFactory.Config())
                .filter(exClosed, ex -> {
                    closedChainInvoked.set(true);
                    return Mono.empty();
                })).verifyComplete();

        assertThat(closedChainInvoked.get()).isFalse();
        assertThat(exClosed.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(exClosed.getResponse().getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");

        // 3. LOCAL_FALLBACK strategy: enforces local limits
        RateLimitRule localRule = RateLimitRule.tokenBucket("tenant-c-local", 2, 0.1, FallbackStrategy.LOCAL_FALLBACK);
        policyCache.put("tenant-c-local", localRule);

        // First 2 calls allowed locally
        for (int i = 0; i < 2; i++) {
            MockServerWebExchange exLocal = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/test")
                            .header("X-Tenant-Id", "tenant-c-local")
                            .header("X-API-Key", "user-local")
                            .build()
            );
            AtomicBoolean chainInvoked = new AtomicBoolean(false);
            StepVerifier.create(filterFactory.apply(new DistributedRateLimitGatewayFilterFactory.Config())
                    .filter(exLocal, ex -> {
                        chainInvoked.set(true);
                        return Mono.empty();
                    })).verifyComplete();
            assertThat(chainInvoked.get()).isTrue();
        }

        // 3rd call rejected with 429 Too Many Requests
        MockServerWebExchange exLocal3 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/test")
                        .header("X-Tenant-Id", "tenant-c-local")
                        .header("X-API-Key", "user-local")
                        .build()
        );
        AtomicBoolean chainInvoked3 = new AtomicBoolean(false);
        StepVerifier.create(filterFactory.apply(new DistributedRateLimitGatewayFilterFactory.Config())
                .filter(exLocal3, ex -> {
                    chainInvoked3.set(true);
                    return Mono.empty();
                })).verifyComplete();
        assertThat(chainInvoked3.get()).isFalse();
        assertThat(exLocal3.getResponse().getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
    }

    @Test
    @DisplayName("d. While OPEN, Redis is not contacted and latency stays low")
    void testD_CircuitBreakerOpen_FastFallbackWithoutRedisContact() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-d", 50, 5.0, FallbackStrategy.FAIL_OPEN);
        redisBehavior = (k, r) -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis connection error"));

        // Trip circuit to OPEN (10 calls)
        for (int i = 0; i < 10; i++) {
            dispatcher.tryAcquire("rl:{tenant-d}:t", rule, 1).block();
        }
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        int callsBeforeOpen = redisDelegateInvocations.get();

        // Perform 10 calls while OPEN
        long startTime = System.nanoTime();
        for (int i = 0; i < 10; i++) {
            RateLimitDecision decision = dispatcher.tryAcquire("rl:{tenant-d}:t", rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
            assertThat(decision.degraded()).isTrue();
        }
        long durationMs = (System.nanoTime() - startTime) / 1_000_000;

        // Redis delegate was NOT contacted at all during the 10 calls
        assertThat(redisDelegateInvocations.get()).isEqualTo(callsBeforeOpen);
        // Fast-fail latency is low (< 50ms for 10 iterations)
        assertThat(durationMs).isLessThan(50);
    }

    @Test
    @DisplayName("e. Restart Redis: circuit goes HALF_OPEN then CLOSED, exact enforcement resumes")
    void testE_RedisRecovery_HalfOpenToClosed() throws Exception {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-e", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        redisBehavior = (k, r) -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis down"));

        // Trip circuit to OPEN (10 calls)
        for (int i = 0; i < 10; i++) {
            dispatcher.tryAcquire("rl:{tenant-e}:t", rule, 1).block();
        }
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // Wait for waitDurationInOpenState (200ms)
        Thread.sleep(250);

        // Redis recovers!
        AtomicInteger remaining = new AtomicInteger(100);
        redisBehavior = (k, r) -> Mono.just(RateLimitDecision.allowed(remaining.decrementAndGet(), 100));

        // Permitted calls in HALF_OPEN (3 calls)
        RateLimitDecision d1 = dispatcher.tryAcquire("rl:{tenant-e}:t", rule, 1).block();
        assertThat(d1).isNotNull();
        assertThat(d1.degraded()).isFalse();
        assertThat(d1.remaining()).isEqualTo(99);

        RateLimitDecision d2 = dispatcher.tryAcquire("rl:{tenant-e}:t", rule, 1).block();
        assertThat(d2).isNotNull();
        assertThat(d2.degraded()).isFalse();
        assertThat(d2.remaining()).isEqualTo(98);

        RateLimitDecision d3 = dispatcher.tryAcquire("rl:{tenant-e}:t", rule, 1).block();
        assertThat(d3).isNotNull();
        assertThat(d3.degraded()).isFalse();
        assertThat(d3.remaining()).isEqualTo(97);

        // Circuit breaker should now transition back to CLOSED
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        // Subsequent calls proceed through Redis with exact enforcement
        RateLimitDecision d4 = dispatcher.tryAcquire("rl:{tenant-e}:t", rule, 1).block();
        assertThat(d4).isNotNull();
        assertThat(d4.remaining()).isEqualTo(96);
    }

    @Test
    @DisplayName("f. 100% denial rate (normal 429s) never opens the circuit")
    void testF_RateLimitDenials_NeverOpenCircuitBreaker() {
        RateLimitRule rule = RateLimitRule.tokenBucket("tenant-f", 100, 10.0, FallbackStrategy.FAIL_OPEN);

        // Redis responds with RateLimitDecision.denied(0, 1000, 100) on each call (HTTP 429)
        redisBehavior = (k, r) -> Mono.just(RateLimitDecision.denied(0L, 1000L, 100L));

        for (int i = 0; i < 20; i++) {
            RateLimitDecision decision = dispatcher.tryAcquire("rl:{tenant-f}:t", rule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isFalse();
            assertThat(decision.degraded()).isFalse();
            assertThat(decision.serviceUnavailable()).isFalse();
        }

        // Circuit breaker must remain CLOSED (429 is a normal business decision, not a backend failure)
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(circuitBreaker.getMetrics().getFailureRate()).isEqualTo(0.0f);
        assertThat(meterRegistry.find("ratelimit.fallback").counter()).isNull();
    }

    @Test
    @DisplayName("g. Two tenants with different strategies behave differently during the same outage")
    void testG_TwoTenantsDifferentStrategies_DuringSameOutage() {
        redisBehavior = (k, r) -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis outage"));

        RateLimitRule tenantA = RateLimitRule.tokenBucket("tenant-open", 100, 10.0, FallbackStrategy.FAIL_OPEN);
        RateLimitRule tenantB = RateLimitRule.tokenBucket("tenant-closed", 100, 10.0, FallbackStrategy.FAIL_CLOSED);

        RateLimitDecision decisionA = dispatcher.tryAcquire("rl:{tenant-open}:t", tenantA, 1).block();
        RateLimitDecision decisionB = dispatcher.tryAcquire("rl:{tenant-closed}:t", tenantB, 1).block();

        // Tenant A is allowed in degraded mode
        assertThat(decisionA).isNotNull();
        assertThat(decisionA.allowed()).isTrue();
        assertThat(decisionA.degraded()).isTrue();

        // Tenant B is rejected with 503 service unavailable
        assertThat(decisionB).isNotNull();
        assertThat(decisionB.allowed()).isFalse();
        assertThat(decisionB.serviceUnavailable()).isTrue();
    }

    @Test
    @DisplayName("h. instance-count: 4 with capacity 100 admits ~25 locally")
    void testH_PartitionedLocalCapacity_WithInstanceCount4() {
        properties.getFallback().setInstanceCount(4);
        redisBehavior = (k, r) -> Mono.error(new io.lettuce.core.RedisConnectionException("Redis unreachable"));

        // Token bucket with capacity 100, refill negligible (0.0001)
        RateLimitRule tokenBucketRule = RateLimitRule.tokenBucket("tenant-h-tb", 100, 0.0001, FallbackStrategy.LOCAL_FALLBACK);
        String tbKey = "rl:{tenant-h-tb}:t";

        // First 25 requests must be allowed locally (100 / 4 = 25)
        for (int i = 0; i < 25; i++) {
            RateLimitDecision decision = dispatcher.tryAcquire(tbKey, tokenBucketRule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
            assertThat(decision.remaining()).isEqualTo(24 - i);
        }

        // 26th request must be denied locally
        RateLimitDecision tbExhausted = dispatcher.tryAcquire(tbKey, tokenBucketRule, 1).block();
        assertThat(tbExhausted).isNotNull();
        assertThat(tbExhausted.allowed()).isFalse();
        assertThat(tbExhausted.remaining()).isZero();

        // Sliding window rule with limit 100, window 10s
        RateLimitRule slidingWindowRule = RateLimitRule.slidingWindow("tenant-h-sw", 100, Duration.ofSeconds(10), FallbackStrategy.LOCAL_FALLBACK);
        String swKey = "rl:{tenant-h-sw}:t";

        // Sliding window fallback to local token bucket divides windowLimit by instance-count (100 / 4 = 25)
        for (int i = 0; i < 25; i++) {
            RateLimitDecision decision = dispatcher.tryAcquire(swKey, slidingWindowRule, 1).block();
            assertThat(decision).isNotNull();
            assertThat(decision.allowed()).isTrue();
        }

        // 26th request denied locally
        RateLimitDecision swExhausted = dispatcher.tryAcquire(swKey, slidingWindowRule, 1).block();
        assertThat(swExhausted).isNotNull();
        assertThat(swExhausted.allowed()).isFalse();
    }
}
