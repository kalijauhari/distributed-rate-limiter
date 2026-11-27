package com.gateway.ratelimit.metrics;

import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimitMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final RateLimitMetrics metrics = new RateLimitMetrics(registry);

    @Test
    void tenantTagIsOtherWithoutExplicitPolicy() {
        assertThat(metrics.tenantTag("anything", false)).isEqualTo("other");
    }

    @Test
    void tenantTagIsCappedAtMaxDistinctTenants() {
        for (int i = 0; i < RateLimitMetrics.MAX_TENANT_TAGS; i++) {
            assertThat(metrics.tenantTag("t" + i, true)).isEqualTo("t" + i);
        }
        assertThat(metrics.tenantTag("overflow", true)).isEqualTo("other");
        assertThat(metrics.tenantTag("t0", true)).isEqualTo("t0");
    }

    @Test
    void recordsDecisionOutcomes() {
        metrics.recordDecision("acme", true, RateLimitDecision.allowed(5, 10));
        metrics.recordDecision("acme", true, RateLimitDecision.denied(0, 100, 10));
        metrics.recordDecision("x", false, RateLimitDecision.degraded(10));

        assertThat(registry.get(RateLimitMetrics.DECISIONS).tag("tenant", "acme").tag("decision", "allowed").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(RateLimitMetrics.DECISIONS).tag("tenant", "acme").tag("decision", "denied").counter().count()).isEqualTo(1.0);
        assertThat(registry.get(RateLimitMetrics.DECISIONS).tag("tenant", "other").tag("decision", "degraded").counter().count()).isEqualTo(1.0);
    }

    @Test
    void timesChecks() {
        Mono.just(1).transform(m -> metrics.time(AlgorithmType.TOKEN_BUCKET, m)).block();
        assertThat(registry.get(RateLimitMetrics.CHECK_DURATION).timer().count()).isEqualTo(1L);
    }
}
