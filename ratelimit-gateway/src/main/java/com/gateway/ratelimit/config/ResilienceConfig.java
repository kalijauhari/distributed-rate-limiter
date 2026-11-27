package com.gateway.ratelimit.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.core.IntervalFunction;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisException;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.List;

/**
 * Resilience configuration for distributed rate limiting.
 *
 * <p>Configures Resilience4j Circuit Breakers to guard Redis operations against slow calls,
 * network partitions, timeouts, and backend outages, enabling immediate fast-path fallback
 * without blocking reactive event loops.
 */
@Configuration
public class ResilienceConfig {

    public static final String REDIS_CIRCUIT_BREAKER_NAME = "redisRateLimiter";
    public static final String CIRCUIT_STATE_GAUGE = "ratelimit.circuit.state";

    private static final List<String> OUTAGE_PREFIXES =
            List.of("BUSY", "LOADING", "OOM", "READONLY", "MASTERDOWN", "CLUSTERDOWN");

    private final RateLimiterProperties properties;

    public ResilienceConfig(RateLimiterProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    /**
     * Builds the production circuit breaker configuration. Shared with tests so they exercise the real settings.
     */
    public static CircuitBreakerConfig buildCircuitBreakerConfig(RateLimiterProperties properties) {
        
        RateLimiterProperties.CircuitBreakerProperties cbProps = properties.getCircuitBreaker();
        Duration slowCallDuration = cbProps.getSlowCallDurationThreshold() != null
                ? cbProps.getSlowCallDurationThreshold()
                : properties.getRedisTimeout();

        return CircuitBreakerConfig.custom()
                .failureRateThreshold(cbProps.getFailureRateThreshold())
                .minimumNumberOfCalls(cbProps.getMinimumNumberOfCalls())
                .slidingWindowSize(cbProps.getSlidingWindowSize())
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .waitIntervalFunctionInOpenState(IntervalFunction.ofRandomized(
                        cbProps.getWaitDurationInOpenState(), cbProps.getOpenStateJitterFactor()))
                .permittedNumberOfCallsInHalfOpenState(cbProps.getPermittedNumberOfCallsInHalfOpenState())
                .slowCallRateThreshold(cbProps.getSlowCallRateThreshold())
                .slowCallDurationThreshold(slowCallDuration)
                .automaticTransitionFromOpenToHalfOpenEnabled(cbProps.isAutomaticTransitionFromOpenToHalfOpenEnabled())
                .recordException(ResilienceConfig::isRedisFailure)
                .build();
    }

    /**
     * Only timeouts and Redis connectivity errors count as breaker failures. Server-side script errors
     * ({@link RedisCommandExecutionException}) and programming errors do not.
     */
    public static boolean isRedisFailure(Throwable error) {
        for (Throwable t = error; t != null; t = (t.getCause() == t ? null : t.getCause())) {
            if (t instanceof RedisCommandExecutionException) {
                String msg = t.getMessage();
                return msg != null && OUTAGE_PREFIXES.stream().anyMatch(msg::startsWith);
            }
            if (t instanceof TimeoutException
                    || t instanceof IOException
                    || t instanceof RedisException
                    || t instanceof RedisConnectionFailureException
                    || t instanceof QueryTimeoutException) {
                return true;
            }
        }
        return false;
    }

    @Bean
    public CircuitBreakerRegistry circuitBreakerRegistry() {
        return CircuitBreakerRegistry.of(buildCircuitBreakerConfig(properties));
    }

    @Bean
    public CircuitBreaker redisRateLimiterCircuitBreaker(CircuitBreakerRegistry registry,
                                                         ObjectProvider<MeterRegistry> meterRegistry) {
        CircuitBreaker breaker = registry.circuitBreaker(REDIS_CIRCUIT_BREAKER_NAME);
        meterRegistry.ifAvailable(mr -> Gauge.builder(CIRCUIT_STATE_GAUGE, breaker, ResilienceConfig::stateValue)
                .description("Redis circuit breaker state: 0=CLOSED, 1=OPEN, 2=HALF_OPEN")
                .tag("name", REDIS_CIRCUIT_BREAKER_NAME)
                .register(mr));
        return breaker;
    }

    private static double stateValue(CircuitBreaker breaker) {
        return switch (breaker.getState()) {
            case OPEN, FORCED_OPEN -> 1;
            case HALF_OPEN -> 2;
            default -> 0;
        };
    }
}
