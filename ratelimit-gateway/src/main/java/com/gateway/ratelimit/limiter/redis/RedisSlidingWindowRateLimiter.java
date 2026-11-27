package com.gateway.ratelimit.limiter.redis;

import com.gateway.ratelimit.core.limiter.RateLimiter;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Objects;

/**
 * Distributed Sliding Window Counter Rate Limiter.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>O(1) Memory Guarantee:</b> Approximates sliding window counts in a single Redis hash
 *       (three fields: {@code ws}, {@code cur}, {@code prev}) rather than storing per-request logs/timestamps in sorted sets.</li>
 *   <li><b>Hash-Tagged Key:</b> Formats Redis key as {@code rl:{<identity>}:sw} guaranteeing single-slot placement in Redis Cluster.</li>
 *   <li><b>Direct Error Propagation:</b> Redis connection/timeout errors propagate into the reactive stream
 *       without swallowing, allowing the resilience layer to execute deterministic circuit breaking and fallbacks.</li>
 * </ul>
 */
@Component
public class RedisSlidingWindowRateLimiter implements RateLimiter {

    private final ReactiveStringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final RedisScript<List> slidingWindowScript;

    @Autowired
    @SuppressWarnings("rawtypes")
    public RedisSlidingWindowRateLimiter(
            ReactiveStringRedisTemplate redisTemplate,
            @Qualifier("slidingWindowScript") RedisScript<List> slidingWindowScript
    ) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.slidingWindowScript = Objects.requireNonNull(slidingWindowScript, "slidingWindowScript must not be null");
    }

    /**
     * Visible for testing and subclassing.
     */
    protected RedisSlidingWindowRateLimiter() {
        this.redisTemplate = null;
        this.slidingWindowScript = null;
    }

    @Override
    public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(rule, "rule must not be null");
        if (permits <= 0) {
            return Mono.error(new IllegalArgumentException("permits must be > 0, got: " + permits));
        }

        long windowMs = rule.window().toMillis();
        long limit = rule.windowLimit();

        String redisKey = key.startsWith("rl:") ? (key.endsWith(":sw") ? key : key + ":sw") : "rl:{" + key + "}:sw";
        List<String> keys = List.of(redisKey);
        List<String> args = List.of(
                String.valueOf(windowMs),
                String.valueOf(limit),
                String.valueOf(permits)
        );

        return redisTemplate.execute(slidingWindowScript, keys, args)
                .next()
                .map(rawList -> {
                    long allowedFlag = ((Number) rawList.get(0)).longValue();
                    long remaining = ((Number) rawList.get(1)).longValue();
                    long retryAfterMillis = ((Number) rawList.get(2)).longValue();

                    boolean allowed = (allowedFlag == 1L);
                    if (allowed) {
                        return RateLimitDecision.allowed(remaining, limit);
                    } else {
                        return RateLimitDecision.denied(remaining, retryAfterMillis, limit);
                    }
                });
    }
}
