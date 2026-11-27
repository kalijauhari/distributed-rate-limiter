package com.gateway.ratelimit.core.model;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable configuration rule defining the rate limit policy for a tenant or route.
 *
 * <p>Design Decision: Uses a Java record to guarantee thread safety, immutability,
 * and zero-allocation value semantics across reactive pipelines. Validation is performed
 * in the compact constructor to prevent invalid state from ever entering the system.
 *
 * @param tenantId          Unique identifier for the tenant or service boundary
 * @param algorithm         Rate limiting algorithm to use (Token Bucket or Sliding Window Counter)
 * @param capacity          Max token capacity for token bucket (burst limit)
 * @param refillPerSecond   Continuous refill rate per second for token bucket
 * @param window            Sliding window duration for sliding window counter
 * @param windowLimit       Maximum allowed requests within the sliding window duration
 * @param fallbackStrategy  Behavior when Redis is unavailable or times out
 */
public record RateLimitRule(
        String tenantId,
        AlgorithmType algorithm,
        long capacity,
        double refillPerSecond,
        Duration window,
        long windowLimit,
        FallbackStrategy fallbackStrategy
) {

    /**
     * Compact constructor enforcing strict domain invariants.
     */
    public RateLimitRule {
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("tenantId must not be null or blank");
        }
        if (algorithm == null) {
            throw new IllegalArgumentException("algorithm must not be null");
        }
        if (fallbackStrategy == null) {
            throw new IllegalArgumentException("fallbackStrategy must not be null");
        }

        if (algorithm == AlgorithmType.TOKEN_BUCKET) {
            if (capacity <= 0) {
                throw new IllegalArgumentException("Token bucket capacity must be > 0, got: " + capacity);
            }
            if (refillPerSecond <= 0) {
                throw new IllegalArgumentException("Token bucket refillPerSecond must be > 0, got: " + refillPerSecond);
            }
        } else if (algorithm == AlgorithmType.SLIDING_WINDOW_COUNTER) {
            if (window == null || window.isZero() || window.isNegative()) {
                throw new IllegalArgumentException("Sliding window duration must be strictly positive, got: " + window);
            }
            if (windowLimit <= 0) {
                throw new IllegalArgumentException("Sliding window limit must be > 0, got: " + windowLimit);
            }
        }
    }

    /**
     * Factory method for creating a Token Bucket rule.
     */
    public static RateLimitRule tokenBucket(
            String tenantId,
            long capacity,
            double refillPerSecond,
            FallbackStrategy fallbackStrategy
    ) {
        return new RateLimitRule(
                tenantId,
                AlgorithmType.TOKEN_BUCKET,
                capacity,
                refillPerSecond,
                Duration.ofSeconds(1),
                capacity,
                fallbackStrategy
        );
    }

    /**
     * Factory method for creating a Sliding Window Counter rule.
     */
    public static RateLimitRule slidingWindow(
            String tenantId,
            long windowLimit,
            Duration window,
            FallbackStrategy fallbackStrategy
    ) {
        return new RateLimitRule(
                tenantId,
                AlgorithmType.SLIDING_WINDOW_COUNTER,
                windowLimit,
                0.0,
                window,
                windowLimit,
                fallbackStrategy
        );
    }
}
