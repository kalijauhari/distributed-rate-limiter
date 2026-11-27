package com.gateway.ratelimit.policy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Objects;

/**
 * Warms up the local in-memory {@link PolicyCache} on application startup by fetching all rules from Redis.
 *
 * <p>Design Decision: Non-blocking and fault tolerant — if Redis is down or slow at boot time,
 * the application logs a warning and proceeds with default policies rather than failing startup.
 */
@Component
public class PolicyWarmupRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(PolicyWarmupRunner.class);

    private final PolicyStore policyStore;
    private final PolicyCache policyCache;

    public PolicyWarmupRunner(PolicyStore policyStore, PolicyCache policyCache) {
        this.policyStore = Objects.requireNonNull(policyStore, "policyStore must not be null");
        this.policyCache = Objects.requireNonNull(policyCache, "policyCache must not be null");
    }

    @Override
    public void run(ApplicationArguments args) {
        log.info("Warming up tenant rate limit policies from Redis...");

        policyStore.getAllPolicies()
                .timeout(Duration.ofSeconds(3))
                .doOnNext(policies -> {
                    policyCache.replaceAll(policies);
                    log.info("Successfully loaded {} tenant policies into local cache on startup", policies.size());
                })
                .doOnError(err -> log.warn("Unable to warm up policies from Redis at startup ({}), using default fallback policies", err.getMessage()))
                .onErrorComplete()
                .subscribe();
    }
}
