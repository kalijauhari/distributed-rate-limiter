package com.gateway.ratelimit.core.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RateLimitRuleTest {

    @Test
    @DisplayName("Should create valid TokenBucket rule")
    void shouldCreateValidTokenBucketRule() {
        RateLimitRule rule = RateLimitRule.tokenBucket(
                "tenant-a",
                100,
                10.0,
                FallbackStrategy.LOCAL_FALLBACK
        );

        assertThat(rule.tenantId()).isEqualTo("tenant-a");
        assertThat(rule.algorithm()).isEqualTo(AlgorithmType.TOKEN_BUCKET);
        assertThat(rule.capacity()).isEqualTo(100);
        assertThat(rule.refillPerSecond()).isEqualTo(10.0);
        assertThat(rule.fallbackStrategy()).isEqualTo(FallbackStrategy.LOCAL_FALLBACK);
    }

    @Test
    @DisplayName("Should create valid SlidingWindow rule")
    void shouldCreateValidSlidingWindowRule() {
        RateLimitRule rule = RateLimitRule.slidingWindow(
                "tenant-b",
                500,
                Duration.ofMinutes(1),
                FallbackStrategy.FAIL_OPEN
        );

        assertThat(rule.tenantId()).isEqualTo("tenant-b");
        assertThat(rule.algorithm()).isEqualTo(AlgorithmType.SLIDING_WINDOW_COUNTER);
        assertThat(rule.windowLimit()).isEqualTo(500);
        assertThat(rule.window()).isEqualTo(Duration.ofMinutes(1));
        assertThat(rule.fallbackStrategy()).isEqualTo(FallbackStrategy.FAIL_OPEN);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "   "})
    @DisplayName("Should throw IllegalArgumentException when tenantId is blank")
    void shouldThrowWhenTenantIdIsBlank(String blankTenant) {
        assertThatThrownBy(() -> new RateLimitRule(
                blankTenant,
                AlgorithmType.TOKEN_BUCKET,
                10,
                1.0,
                Duration.ofSeconds(1),
                10,
                FallbackStrategy.FAIL_OPEN
        )).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("tenantId must not be null or blank");
    }

    @Test
    @DisplayName("Should throw when null algorithm or fallback strategy")
    void shouldThrowWhenAlgorithmOrFallbackNull() {
        assertThatThrownBy(() -> new RateLimitRule(
                "tenant-1",
                null,
                10,
                1.0,
                Duration.ofSeconds(1),
                10,
                FallbackStrategy.FAIL_OPEN
        )).isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new RateLimitRule(
                "tenant-1",
                AlgorithmType.TOKEN_BUCKET,
                10,
                1.0,
                Duration.ofSeconds(1),
                10,
                null
        )).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Should throw when TokenBucket capacity <= 0 or refill <= 0")
    void shouldThrowWhenTokenBucketParamsInvalid() {
        assertThatThrownBy(() -> RateLimitRule.tokenBucket("tenant-1", 0, 10.0, FallbackStrategy.FAIL_OPEN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("capacity must be > 0");

        assertThatThrownBy(() -> RateLimitRule.tokenBucket("tenant-1", 10, 0.0, FallbackStrategy.FAIL_OPEN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("refillPerSecond must be > 0");
    }

    @Test
    @DisplayName("Should throw when SlidingWindow window is null/zero or limit <= 0")
    void shouldThrowWhenSlidingWindowParamsInvalid() {
        assertThatThrownBy(() -> RateLimitRule.slidingWindow("tenant-1", 0, Duration.ofSeconds(10), FallbackStrategy.FAIL_OPEN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Sliding window limit must be > 0");

        assertThatThrownBy(() -> RateLimitRule.slidingWindow("tenant-1", 10, Duration.ZERO, FallbackStrategy.FAIL_OPEN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duration must be strictly positive");
    }
}
