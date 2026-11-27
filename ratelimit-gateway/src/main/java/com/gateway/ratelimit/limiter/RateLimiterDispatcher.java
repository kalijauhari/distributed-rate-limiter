package com.gateway.ratelimit.limiter;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.limiter.RateLimiter;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.redis.RedisSlidingWindowRateLimiter;
import com.gateway.ratelimit.limiter.redis.RedisTokenBucketRateLimiter;
import com.gateway.ratelimit.limiter.resilience.ResilientRateLimiter;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.Optional;

/**
 * Dispatches rate limit evaluations to the appropriate algorithm rate limiter
 * wrapped by {@link ResilientRateLimiter}.
 *
 * <p>Design Decision: Encapsulates routing logic between Redis Token Bucket and Redis Sliding Window Counter,
 * decorating each with the resilience layer (timeouts, circuit breaker, multi-strategy fallback).
 */
@Component
public class RateLimiterDispatcher {

    private final RedisTokenBucketRateLimiter tokenBucketRateLimiter;
    private final RedisSlidingWindowRateLimiter slidingWindowRateLimiter;
    private final LocalInMemoryRateLimiter localInMemoryRateLimiter;
    private final CircuitBreaker circuitBreaker;
    private final RateLimiterProperties properties;
    private final Optional<MeterRegistry> meterRegistry;

    private final ResilientRateLimiter resilientTokenBucketLimiter;
    private final ResilientRateLimiter resilientSlidingWindowLimiter;

    @Autowired
    public RateLimiterDispatcher(RedisTokenBucketRateLimiter tokenBucketRateLimiter,
                                 RedisSlidingWindowRateLimiter slidingWindowRateLimiter,
                                 LocalInMemoryRateLimiter localInMemoryRateLimiter,
                                 CircuitBreaker redisRateLimiterCircuitBreaker,
                                 RateLimiterProperties properties,
                                 Optional<MeterRegistry> meterRegistry) {
        this.tokenBucketRateLimiter = Objects.requireNonNull(tokenBucketRateLimiter, "tokenBucketRateLimiter must not be null");
        this.slidingWindowRateLimiter = Objects.requireNonNull(slidingWindowRateLimiter, "slidingWindowRateLimiter must not be null");
        this.localInMemoryRateLimiter = Objects.requireNonNull(localInMemoryRateLimiter, "localInMemoryRateLimiter must not be null");
        this.circuitBreaker = Objects.requireNonNull(redisRateLimiterCircuitBreaker, "redisRateLimiterCircuitBreaker must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.meterRegistry = meterRegistry != null ? meterRegistry : Optional.empty();

        this.resilientTokenBucketLimiter = new ResilientRateLimiter(
                tokenBucketRateLimiter, localInMemoryRateLimiter, circuitBreaker, properties, this.meterRegistry
        );
        this.resilientSlidingWindowLimiter = new ResilientRateLimiter(
                slidingWindowRateLimiter, localInMemoryRateLimiter, circuitBreaker, properties, this.meterRegistry
        );
    }

    /**
     * Dispatches an acquisition request to the selected resilient rate limiter.
     *
     * @param key     Rate limiting key (e.g. "rl:{tenant1}:u:user1")
     * @param rule    Rate limit rule containing algorithm type and rate parameters
     * @param permits Number of permits requested
     * @return Mono emitting the rate limit decision
     */
    public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
        RateLimiter limiter = getResilientLimiter(rule.algorithm());
        return limiter.tryAcquire(key, rule, permits);
    }

    /**
     * Dispatches an acquisition request directly against the local in-memory rate limiter.
     */
    public Mono<RateLimitDecision> tryAcquireLocal(String key, RateLimitRule rule, int permits) {
        return localInMemoryRateLimiter.tryAcquire(key, rule, permits);
    }

    /**
     * Resolves the resilient rate limiter decorator corresponding to the given algorithm type.
     */
    public ResilientRateLimiter getResilientLimiter(AlgorithmType algorithm) {
        if (algorithm == null) {
            return resilientTokenBucketLimiter;
        }
        return switch (algorithm) {
            case TOKEN_BUCKET -> resilientTokenBucketLimiter;
            case SLIDING_WINDOW_COUNTER -> resilientSlidingWindowLimiter;
        };
    }

    /**
     * Resolves the raw underlying distributed rate limiter implementation.
     */
    public RateLimiter getLimiter(AlgorithmType algorithm) {
        if (algorithm == null) {
            return tokenBucketRateLimiter;
        }
        return switch (algorithm) {
            case TOKEN_BUCKET -> tokenBucketRateLimiter;
            case SLIDING_WINDOW_COUNTER -> slidingWindowRateLimiter;
        };
    }

    public LocalInMemoryRateLimiter getLocalLimiter() {
        return localInMemoryRateLimiter;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }
}
