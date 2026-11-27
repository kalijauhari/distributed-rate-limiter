package com.gateway.ratelimit.core.limiter;

import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Thread-safe, in-memory Token Bucket rate limiter backed by a Caffeine cache.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>Lazy Refill:</b> Refill tokens are computed on-demand from elapsed time, avoiding background timers or threads.</li>
 *   <li><b>Memory Bound:</b> Uses Caffeine with {@code maximumSize} and {@code expireAfterAccess} to prevent memory leaks from idle keys.</li>
 *   <li><b>Concurrency &amp; Atomicity:</b> Per-key token mutations are isolated to individual synchronized bucket objects, eliminating global lock contention.</li>
 *   <li><b>Deterministic Testing:</b> Accepts an injected {@link Clock} to allow precise, instantaneous time travel during unit tests.</li>
 * </ul>
 */
public class LocalInMemoryRateLimiter implements RateLimiter {

    private static final long DEFAULT_MAX_SIZE = 100_000L;
    private static final Duration DEFAULT_EXPIRE_AFTER_ACCESS = Duration.ofMinutes(10);

    private final Cache<String, TokenBucketState> buckets;
    private final Clock clock;

    /**
     * Creates a LocalInMemoryRateLimiter with custom Clock, maximum size, and idle expiration.
     *
     * @param clock             Time source
     * @param maximumSize       Maximum number of tracked keys
     * @param expireAfterAccess Duration after last access before an idle key is evicted
     */
    public LocalInMemoryRateLimiter(Clock clock, long maximumSize, Duration expireAfterAccess) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.buckets = Caffeine.newBuilder()
                .ticker(() -> currentNanoTime())
                .maximumSize(maximumSize)
                .expireAfterAccess(expireAfterAccess)
                .build();
    }

    /**
     * Creates a LocalInMemoryRateLimiter with a custom Clock and default cache sizing.
     *
     * @param clock Time source
     */
    public LocalInMemoryRateLimiter(Clock clock) {
        this(clock, DEFAULT_MAX_SIZE, DEFAULT_EXPIRE_AFTER_ACCESS);
    }

    /**
     * Creates a LocalInMemoryRateLimiter using the system UTC clock and default cache sizing.
     */
    public LocalInMemoryRateLimiter() {
        this(Clock.systemUTC(), DEFAULT_MAX_SIZE, DEFAULT_EXPIRE_AFTER_ACCESS);
    }

    @Override
    public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(rule, "rule must not be null");
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be > 0, got: " + permits);
        }

        return Mono.fromCallable(() -> evaluate(key, rule, permits));
    }

    private RateLimitDecision evaluate(String key, RateLimitRule rule, int permits) {
        long effectiveCapacity;
        double effectiveRefillRate;

        if (rule.algorithm() == AlgorithmType.TOKEN_BUCKET) {
            effectiveCapacity = rule.capacity();
            effectiveRefillRate = rule.refillPerSecond();
        } else {
            effectiveCapacity = rule.windowLimit();
            double windowSeconds = rule.window().toMillis() / 1000.0;
            effectiveRefillRate = (windowSeconds > 0) ? (rule.windowLimit() / windowSeconds) : rule.windowLimit();
        }

        long nowNanos = currentNanoTime();

        TokenBucketState bucket = buckets.asMap().computeIfAbsent(
                key,
                k -> new TokenBucketState(effectiveCapacity, nowNanos)
        );

        return bucket.tryConsume(effectiveCapacity, effectiveRefillRate, permits, nowNanos);
    }

    private long currentNanoTime() {
        Instant instant = clock.instant();
        return instant.getEpochSecond() * 1_000_000_000L + instant.getNano();
    }

    /**
     * Forces eviction of expired entries (useful for testing and deterministic cache maintenance).
     */
    public void cleanUp() {
        buckets.cleanUp();
    }

    /**
     * Returns the approximate number of active keys in cache.
     */
    public long estimatedSize() {
        return buckets.estimatedSize();
    }

    /**
     * Internal mutable state representing a single token bucket.
     * All operations on a single bucket instance are synchronized.
     */
    private static final class TokenBucketState {
        private double tokens;
        private long lastRefillNanos;

        TokenBucketState(double initialTokens, long initialNanos) {
            this.tokens = initialTokens;
            this.lastRefillNanos = initialNanos;
        }

        synchronized RateLimitDecision tryConsume(long capacity, double refillPerSecond, int permits, long currentNanos) {
            if (currentNanos > lastRefillNanos && lastRefillNanos > 0) {
                long elapsedNanos = currentNanos - lastRefillNanos;
                double tokensToAdd = (elapsedNanos / 1_000_000_000.0) * refillPerSecond;
                this.tokens = Math.min((double) capacity, this.tokens + tokensToAdd);
                this.lastRefillNanos = currentNanos;
            } else if (lastRefillNanos == 0) {
                this.lastRefillNanos = currentNanos;
            }

            if (this.tokens >= permits) {
                this.tokens -= permits;
                long remaining = (long) Math.floor(this.tokens);
                return RateLimitDecision.allowed(remaining, capacity);
            } else {
                double deficit = permits - this.tokens;
                long retryAfterMillis = (long) Math.ceil((deficit / refillPerSecond) * 1000.0);
                long remaining = (long) Math.max(0, Math.floor(this.tokens));
                return RateLimitDecision.denied(remaining, retryAfterMillis, capacity);
            }
        }
    }
}
