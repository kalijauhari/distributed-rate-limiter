package com.gateway.ratelimit.core.limiter;

import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import reactor.core.publisher.Mono;

/**
 * Core contract for rate limiting implementations (in-memory local, Redis distributed, resilient decorators).
 *
 * <p>Design Decision: Returns a reactive {@link Mono} to preserve non-blocking semantics throughout
 * the pipeline. The interface accepts a raw {@code key} string to remain agnostic of header or
 * context resolution strategies.
 */
public interface RateLimiter {

    /**
     * Attempts to acquire the requested number of permits against the given key and rule.
     *
     * @param key     Rate limit target key (e.g. "rl:{tenant1}:user123")
     * @param rule    Rate limit rule defining capacity, refill rate, or sliding window
     * @param permits Number of permits / tokens requested
     * @return Mono emitting the rate limit decision
     */
    Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits);

    /**
     * Attempts to acquire a single permit against the given key and rule.
     *
     * @param key  Rate limit target key
     * @param rule Rate limit rule
     * @return Mono emitting the rate limit decision
     */
    default Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule) {
        return tryAcquire(key, rule, 1);
    }
}
