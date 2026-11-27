package com.gateway.ratelimit.metrics;

import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Micrometer instrumentation for rate limit decisions and check latency.
 *
 * <p>The {@code tenant} tag is bounded: only tenants with an explicit policy are labelled with their id, at most
 * {@value #MAX_TENANT_TAGS} distinct ids are ever admitted, and everything else is reported as {@value #OTHER}.
 */
@Component
public class RateLimitMetrics {

    public static final String DECISIONS = "ratelimit.decisions";
    public static final String CHECK_DURATION = "ratelimit.check.duration";
    public static final int MAX_TENANT_TAGS = 100;
    public static final String OTHER = "other";

    private final MeterRegistry registry;
    private final Map<String, Boolean> admittedTenants = new ConcurrentHashMap<>();
    private final Map<AlgorithmType, Timer> timers = new ConcurrentHashMap<>();

    public RateLimitMetrics(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
    }

    public String tenantTag(String tenantId, boolean hasExplicitPolicy) {
        if (!hasExplicitPolicy || tenantId == null) {
            return OTHER;
        }
        if (admittedTenants.containsKey(tenantId)) {
            return tenantId;
        }
        synchronized (admittedTenants) {
            if (admittedTenants.containsKey(tenantId)) {
                return tenantId;
            }
            if (admittedTenants.size() >= MAX_TENANT_TAGS) {
                return OTHER;
            }
            admittedTenants.put(tenantId, Boolean.TRUE);
            return tenantId;
        }
    }

    public void recordDecision(String tenantId, boolean hasExplicitPolicy, RateLimitDecision decision) {
        String outcome;
        if (decision.serviceUnavailable()) {
            outcome = "unavailable";
        } else if (!decision.allowed()) {
            outcome = "denied";
        } else if (decision.degraded()) {
            outcome = "degraded";
        } else {
            outcome = "allowed";
        }
        registry.counter(DECISIONS, "tenant", tenantTag(tenantId, hasExplicitPolicy), "decision", outcome).increment();
    }

    public <T> Mono<T> time(AlgorithmType algorithm, Mono<T> source) {
        AlgorithmType alg = algorithm != null ? algorithm : AlgorithmType.TOKEN_BUCKET;
        Timer timer = timers.computeIfAbsent(alg, a -> Timer.builder(CHECK_DURATION)
                .description("Duration of a rate limit check (Redis call, including fallback)")
                .tag("algorithm", a.name())
                .publishPercentileHistogram()
                .register(registry));
        return Mono.defer(() -> {
            long start = System.nanoTime();
            return source.doFinally(signal -> timer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS));
        });
    }
}
