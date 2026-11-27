package com.gateway.ratelimit.limiter;

import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.filter.DistributedRateLimitGatewayFilterFactory;
import com.gateway.ratelimit.filter.RateLimitResponseHandler;
import com.gateway.ratelimit.filter.RequestContextResolver;
import com.gateway.ratelimit.policy.PolicyCache;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Chaos & resilience integration tests verifying API Gateway behavior when Redis fails,
 * times out, or has an open circuit breaker across all supported Fallback Strategies.
 */
class RedisFailureChaosIntegrationTest {

    private RateLimiterDispatcher failingDispatcher;
    private PolicyCache policyCache;
    private RequestContextResolver contextResolver;
    private RateLimitResponseHandler responseHandler;
    private DistributedRateLimitGatewayFilterFactory filterFactory;

    @BeforeEach
    void setUp() {
        com.gateway.ratelimit.config.RateLimiterProperties properties = new com.gateway.ratelimit.config.RateLimiterProperties();
        LocalInMemoryRateLimiter localLimiter = new LocalInMemoryRateLimiter();
        policyCache = new PolicyCache(properties);
        contextResolver = new RequestContextResolver(properties);
        responseHandler = new RateLimitResponseHandler();

        // Stub dispatcher where Redis calls always fail/time out
        failingDispatcher = new RateLimiterDispatcher(
                new com.gateway.ratelimit.limiter.redis.RedisTokenBucketRateLimiter() {
                    @Override
                    public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                        return Mono.error(new io.lettuce.core.RedisConnectionException("Redis connection refused / cluster down"));
                    }
                },
                new com.gateway.ratelimit.limiter.redis.RedisSlidingWindowRateLimiter() {
                    @Override
                    public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
                        return Mono.error(new io.lettuce.core.RedisConnectionException("Redis connection refused / cluster down"));
                    }
                },
                localLimiter,
                io.github.resilience4j.circuitbreaker.CircuitBreaker.ofDefaults("testCircuitBreaker"),
                properties,
                java.util.Optional.empty()
        );

        filterFactory = new DistributedRateLimitGatewayFilterFactory(
                failingDispatcher,
                policyCache,
                contextResolver,
                responseHandler
        );
    }

    @Test
    @DisplayName("Chaos Test: Redis down with FAIL_OPEN allows requests to proceed through gateway")
    void shouldAllowTrafficWhenRedisIsDownAndFailOpenConfigured() {
        String tenantId = "tenant-fail-open";
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 10, 5.0, FallbackStrategy.FAIL_OPEN);
        policyCache.put(tenantId, rule);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/data")
                .header("X-Tenant-Id", tenantId)
                .header("X-API-Key", "user-123")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean chainInvoked = new AtomicBoolean(false);
        GatewayFilterChain chain = ex -> {
            chainInvoked.set(true);
            return Mono.empty();
        };

        DistributedRateLimitGatewayFilterFactory.Config config = new DistributedRateLimitGatewayFilterFactory.Config()
                .setDualLayer(true)
                .setAppendHeaders(true);

        StepVerifier.create(filterFactory.apply(config).filter(exchange, chain))
                .verifyComplete();

        assertThat(chainInvoked.get()).isTrue();
        assertThat(exchange.getResponse().getHeaders().getFirst("X-RateLimit-Limit")).isEqualTo("10");
        assertThat(exchange.getResponse().getHeaders().getFirst("X-RateLimit-Degraded")).isEqualTo("true");
        assertThat(exchange.getResponse().getHeaders().getFirst("X-RateLimit-Remaining")).isNull();
    }

    @Test
    @DisplayName("Chaos Test: Redis down with FAIL_CLOSED rejects requests with HTTP 503")
    void shouldRejectTrafficWhenRedisIsDownAndFailClosedConfigured() {
        String tenantId = "tenant-fail-closed";
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 10, 5.0, FallbackStrategy.FAIL_CLOSED);
        policyCache.put(tenantId, rule);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/data")
                .header("X-Tenant-Id", tenantId)
                .header("X-API-Key", "user-123")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean chainInvoked = new AtomicBoolean(false);
        GatewayFilterChain chain = ex -> {
            chainInvoked.set(true);
            return Mono.empty();
        };

        DistributedRateLimitGatewayFilterFactory.Config config = new DistributedRateLimitGatewayFilterFactory.Config()
                .setDualLayer(true)
                .setAppendHeaders(true);

        StepVerifier.create(filterFactory.apply(config).filter(exchange, chain))
                .verifyComplete();

        assertThat(chainInvoked.get()).isFalse();
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(exchange.getResponse().getHeaders().getFirst("Retry-After")).isEqualTo("1");
    }

    @Test
    @DisplayName("Chaos Test: Redis down with LOCAL_FALLBACK locally limits requests per node")
    void shouldEnforceLocalLimitsWhenRedisIsDownAndLocalFallbackConfigured() {
        String tenantId = "tenant-local-fallback";
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 2, 0.1, FallbackStrategy.LOCAL_FALLBACK);
        policyCache.put(tenantId, rule);

        DistributedRateLimitGatewayFilterFactory.Config config = new DistributedRateLimitGatewayFilterFactory.Config()
                .setDualLayer(false)
                .setAppendHeaders(true);

        // Request 1: Allowed by local bucket (remaining 1)
        MockServerWebExchange exchange1 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/data")
                        .header("X-Tenant-Id", tenantId)
                        .header("X-API-Key", "user-local")
                        .build()
        );
        AtomicBoolean chain1 = new AtomicBoolean(false);
        StepVerifier.create(filterFactory.apply(config).filter(exchange1, ex -> { chain1.set(true); return Mono.empty(); }))
                .verifyComplete();
        assertThat(chain1.get()).isTrue();
        assertThat(exchange1.getResponse().getHeaders().getFirst("X-RateLimit-Remaining")).isEqualTo("1");

        // Request 2: Allowed by local bucket (remaining 0)
        MockServerWebExchange exchange2 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/data")
                        .header("X-Tenant-Id", tenantId)
                        .header("X-API-Key", "user-local")
                        .build()
        );
        AtomicBoolean chain2 = new AtomicBoolean(false);
        StepVerifier.create(filterFactory.apply(config).filter(exchange2, ex -> { chain2.set(true); return Mono.empty(); }))
                .verifyComplete();
        assertThat(chain2.get()).isTrue();
        assertThat(exchange2.getResponse().getHeaders().getFirst("X-RateLimit-Remaining")).isEqualTo("0");

        // Request 3: Denied by local bucket (exhausted -> 429)
        MockServerWebExchange exchange3 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/data")
                        .header("X-Tenant-Id", tenantId)
                        .header("X-API-Key", "user-local")
                        .build()
        );
        AtomicBoolean chain3 = new AtomicBoolean(false);
        StepVerifier.create(filterFactory.apply(config).filter(exchange3, ex -> { chain3.set(true); return Mono.empty(); }))
                .verifyComplete();
        assertThat(chain3.get()).isFalse();
        assertThat(exchange3.getResponse().getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
    }
}
