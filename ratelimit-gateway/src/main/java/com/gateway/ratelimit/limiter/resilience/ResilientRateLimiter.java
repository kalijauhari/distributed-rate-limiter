package com.gateway.ratelimit.limiter.resilience;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.limiter.RateLimiter;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.Optional;

import com.gateway.ratelimit.config.ResilienceConfig;

/**
 * Resilient decorator implementing {@link RateLimiter} that guards underlying rate limiter calls
 * with reactive timeouts, a Resilience4j circuit breaker, and automatic multi-strategy fallback.
 *
 * <p>Operator Execution Order:
 * <ol>
 *   <li><b>Timeout First:</b> {@code delegate.tryAcquire(key, rule, permits).timeout(redisTimeout)}
 *       applies directly to the Redis reactive call. If Redis is slow or stalls, a {@link java.util.concurrent.TimeoutException}
 *       is emitted as a reactive error signal.</li>
 *   <li><b>Circuit Breaker Second:</b> {@code .transformDeferred(CircuitBreakerOperator.of(circuitBreaker))} wraps the timed-out
 *       call. Because the timeout occurs <i>inside</i> the circuit breaker, timeout exceptions count as circuit breaker failures.
 *       Normal denied decisions (HTTP 429) emit a normal {@link RateLimitDecision} value on {@code onNext} and therefore
 *       do NOT count as failures.</li>
 *   <li><b>Fallback Recovery:</b> {@code .onErrorResume(error -> handleFallback(key, rule, permits, error))} catches any Redis errors,
 *       timeouts, or fast-fail {@link io.github.resilience4j.circuitbreaker.CallNotPermittedException} (when OPEN) and applies
 *       the configured {@link FallbackStrategy}.</li>
 * </ol>
 */
public class ResilientRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(ResilientRateLimiter.class);

    private final RateLimiter delegate;
    private final LocalInMemoryRateLimiter localFallbackLimiter;
    private final CircuitBreaker circuitBreaker;
    private final RateLimiterProperties properties;
    private final MeterRegistry meterRegistry;

    public ResilientRateLimiter(
            RateLimiter delegate,
            LocalInMemoryRateLimiter localFallbackLimiter,
            CircuitBreaker circuitBreaker,
            RateLimiterProperties properties,
            Optional<MeterRegistry> meterRegistry
    ) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.localFallbackLimiter = Objects.requireNonNull(localFallbackLimiter, "localFallbackLimiter must not be null");
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker, "circuitBreaker must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.meterRegistry = meterRegistry != null ? meterRegistry.orElse(null) : null;
    }

    @Override
    public Mono<RateLimitDecision> tryAcquire(String key, RateLimitRule rule, int permits) {
        return Mono.defer(() -> delegate.tryAcquire(key, rule, permits)
                .timeout(properties.getRedisTimeout()))
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker))
                .onErrorResume(error -> {
                    if (isEligibleForFallback(error)) {
                        return handleFallback(key, rule, permits, error);
                    }
                    log.error("Unexpected non-recoverable error during rate limit evaluation for key '{}': {}", key, error.getMessage(), error);
                    return Mono.error(error);
                });
    }

 
    /**
     * Falls back only for an open circuit or the same failures the breaker counts
     * (timeouts, connectivity errors, outage-type Redis replies). Script bugs and
     * programming errors are logged at ERROR and propagated.
     */
    private boolean isEligibleForFallback(Throwable error) {
        return error instanceof io.github.resilience4j.circuitbreaker.CallNotPermittedException
                || ResilienceConfig.isRedisFailure(error);
    }

    /**
     * Fallback handler invoked when Redis encounters an error, timeout, or open circuit breaker.
     */
    public Mono<RateLimitDecision> handleFallback(String key, RateLimitRule rule, int permits, Throwable error) {
        FallbackStrategy strategy = rule.fallbackStrategy() != null ? rule.fallbackStrategy() : FallbackStrategy.FAIL_OPEN;

        log.warn("Rate limit check failed for key: '{}'. Error: [{}]. Applying fallback strategy: {}",
                key, error.getClass().getSimpleName() + " - " + error.getMessage(), strategy);

        recordFallbackMetrics(strategy, error);

        return switch (strategy) {
            case FAIL_OPEN -> Mono.just(RateLimitDecision.degraded(rule.capacity()));
            case FAIL_CLOSED -> Mono.just(RateLimitDecision.serviceUnavailable(1000L, rule.capacity()));
            case LOCAL_FALLBACK -> evaluateLocalFallback(key, rule, permits);
        };
    }

    /**
     * Evaluates fallback against node-local token bucket scaled by instance count.
     */
    private Mono<RateLimitDecision> evaluateLocalFallback(String key, RateLimitRule rule, int permits) {
        int instanceCount = properties.getFallback().getInstanceCount();

        RateLimitRule partitionedRule;
        if (rule.algorithm() == AlgorithmType.TOKEN_BUCKET) {
            long localCapacity = Math.max(1, rule.capacity() / instanceCount);
            double localRefill = rule.refillPerSecond() / instanceCount;
            partitionedRule = RateLimitRule.tokenBucket(rule.tenantId(), localCapacity, localRefill, FallbackStrategy.LOCAL_FALLBACK);
        } else {
            long windowSeconds = (rule.window() != null && !rule.window().isZero()) ? Math.max(1, rule.window().toSeconds()) : 1L;
            long localCapacity = Math.max(1, rule.windowLimit() / instanceCount);
            double localRefill = ((double) rule.windowLimit() / windowSeconds) / instanceCount;
            partitionedRule = RateLimitRule.tokenBucket(rule.tenantId(), localCapacity, localRefill, FallbackStrategy.LOCAL_FALLBACK);
        }

        return localFallbackLimiter.tryAcquire(key, partitionedRule, permits);
    }

    /**
     * Records fallback counter metrics tagged strictly with strategy and error class name.
     */
    private void recordFallbackMetrics(FallbackStrategy strategy, Throwable error) {
        if (meterRegistry != null) {
            try {
                meterRegistry.counter("ratelimit.fallback",
                        "strategy", strategy.name(),
                        "error", error.getClass().getSimpleName()
                ).increment();
            } catch (Exception e) {
                log.debug("Failed to record fallback metric", e);
            }
        }
    }

    public RateLimiter getDelegate() {
        return delegate;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public LocalInMemoryRateLimiter getLocalFallbackLimiter() {
        return localFallbackLimiter;
    }
}
