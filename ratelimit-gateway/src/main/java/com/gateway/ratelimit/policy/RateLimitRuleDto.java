package com.gateway.ratelimit.policy;

import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitRule;
import jakarta.validation.constraints.Pattern;

import java.time.Duration;

/**
 * Data Transfer Object for rate limit policy configuration in Admin REST API and Redis JSON storage.
 */
public record RateLimitRuleDto(
        @Pattern(regexp = "^[a-zA-Z0-9_-]{1,64}$", message = "tenantId must be alphanumeric, dash, or underscore and max 64 characters")
        String tenantId,
        AlgorithmType algorithm,
        Long capacity,
        Double refillPerSecond,
        Long windowSeconds,
        Long windowLimit,
        FallbackStrategy fallbackStrategy
) {

    public RateLimitRule toRule(String overrideTenantId) {
        String effectiveTenant = (overrideTenantId != null && !overrideTenantId.isBlank()) ? overrideTenantId : this.tenantId;
        AlgorithmType alg = (this.algorithm != null) ? this.algorithm : AlgorithmType.TOKEN_BUCKET;
        FallbackStrategy fallback = (this.fallbackStrategy != null) ? this.fallbackStrategy : FallbackStrategy.LOCAL_FALLBACK;

        if (alg == AlgorithmType.TOKEN_BUCKET) {
            long cap = (this.capacity != null) ? this.capacity : 100L;
            double refill = (this.refillPerSecond != null) ? this.refillPerSecond : 20.0;
            return RateLimitRule.tokenBucket(effectiveTenant, cap, refill, fallback);
        } else {
            long winSec = (this.windowSeconds != null) ? this.windowSeconds : 60L;
            long limit = (this.windowLimit != null) ? this.windowLimit : 1000L;
            return RateLimitRule.slidingWindow(effectiveTenant, limit, Duration.ofSeconds(winSec), fallback);
        }
    }

    public static RateLimitRuleDto fromRule(RateLimitRule rule) {
        if (rule == null) {
            return null;
        }
        return new RateLimitRuleDto(
                rule.tenantId(),
                rule.algorithm(),
                rule.capacity(),
                rule.refillPerSecond(),
                (rule.window() != null) ? rule.window().toSeconds() : 60L,
                rule.windowLimit(),
                rule.fallbackStrategy()
        );
    }
}
