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
 * Distributed Token Bucket Rate Limiter executing atomic Lua scripts on Redis.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>Non-blocking Execution:</b> Uses {@link ReactiveStringRedisTemplate} over Lettuce Netty event loops.</li>
 *   <li><b>Cluster-Safe Hash Tagging:</b> Redis keys are formatted as {@code rl:{<identity>}:tb} ensuring all operations
 *       for the same identity map to the identical Redis cluster hash slot.</li>
 *   <li><b>Uncaught Errors by Design:</b> Connection issues, timeouts, and cluster failures propagate as
 *       {@link Mono#error(Throwable)} to be intercepted and managed deterministically by the resilience decorator layer.</li>
 * </ul>
 */
@Component
public class RedisTokenBucketRateLimiter implements RateLimiter {

    private final ReactiveStringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final RedisScript<List> tokenBucketScript;

    @Autowired
    @SuppressWarnings("rawtypes")
    public RedisTokenBucketRateLimiter(
            ReactiveStringRedisTemplate redisTemplate,
            @Qualifier("tokenBucketScript") RedisScript<List> tokenBucketScript
    ) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.tokenBucketScript = Objects.requireNonNull(tokenBucketScript, "tokenBucketScript must not be null");
    }

    /**
     * Visible for testing and subclassing.
     */
    protected RedisTokenBucketRateLimiter() {
        this.redisTemplate = null;
        this.tokenBucketScript = null;
    }

    @Override
    public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(rule, "rule must not be null");
        if (permits <= 0) {
            return Mono.error(new IllegalArgumentException("permits must be > 0, got: " + permits));
        }

        String redisKey = key.startsWith("rl:") ? (key.endsWith(":tb") ? key : key + ":tb") : "rl:{" + key + "}:tb";
        List<String> keys = List.of(redisKey);
        List<String> args = List.of(
                String.valueOf(rule.capacity()),
                String.valueOf(rule.refillPerSecond()),
                String.valueOf(permits)
        );

        return redisTemplate.execute(tokenBucketScript, keys, args)
                .next()
                .map(rawList -> {
                    long allowedFlag = ((Number) rawList.get(0)).longValue();
                    long remaining = ((Number) rawList.get(1)).longValue();
                    long retryAfterMillis = ((Number) rawList.get(2)).longValue();

                    boolean allowed = (allowedFlag == 1L);
                    if (allowed) {
                        return RateLimitDecision.allowed(remaining, rule.capacity());
                    } else {
                        return RateLimitDecision.denied(remaining, retryAfterMillis, rule.capacity());
                    }
                });
    }
}
