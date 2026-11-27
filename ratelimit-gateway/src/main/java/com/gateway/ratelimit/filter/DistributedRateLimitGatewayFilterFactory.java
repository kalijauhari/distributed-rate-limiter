package com.gateway.ratelimit.filter;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.core.model.RequestContext;
import com.gateway.ratelimit.limiter.RateLimiterDispatcher;
import com.gateway.ratelimit.metrics.RateLimitMetrics;
import com.gateway.ratelimit.policy.PolicyCache;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Spring Cloud Gateway filter factory implementing two-layer distributed rate limiting.
 *
 * <ol>
 *   <li><b>User layer</b> ({@code rl:{tenant}:u:{user}}): the tenant's rule as configured.</li>
 *   <li><b>Tenant layer</b> ({@code rl:{tenant}:t}): the same rule scaled by
 *       {@code rl.tenant-capacity-multiplier}, so one tenant bucket is shared by all of its users.</li>
 * </ol>
 *
 * <p>Design decisions:
 * <ul>
 *   <li><b>Sequential layers:</b> the user layer is checked first; a denied user never consumes tenant quota.</li>
 *   <li><b>Unknown tenants:</b> tenants without an explicit policy share one {@code default} bucket,
 *       so rotating client-supplied tenant IDs cannot create unlimited buckets or Redis keys.</li>
 *   <li><b>Bounded user IDs:</b> identifiers longer than 64 characters are hashed before use in a Redis key.</li>
 *   <li><b>Fixed cost:</b> permits come from route configuration only; client headers cannot change them.</li>
 *   <li><b>Hash tags:</b> keys carry the tenant in braces, so both layers map to one Redis Cluster slot.
 *       Tradeoff: a very large tenant concentrates its keys on one shard.</li>
 * </ul>
 */
@Component
public class DistributedRateLimitGatewayFilterFactory
        extends AbstractGatewayFilterFactory<DistributedRateLimitGatewayFilterFactory.Config> {

    private final RateLimiterDispatcher rateLimiterDispatcher;
    private final PolicyCache policyCache;
    private final RequestContextResolver contextResolver;
    private final RateLimitResponseHandler responseHandler;
    private final RateLimitMetrics metrics;
    private final RateLimiterProperties properties;

    public DistributedRateLimitGatewayFilterFactory(RateLimiterDispatcher rateLimiterDispatcher,
                                                   PolicyCache policyCache,
                                                   RequestContextResolver contextResolver,
                                                   RateLimitResponseHandler responseHandler) {
        this(rateLimiterDispatcher, policyCache, contextResolver, responseHandler,
                Optional.empty(), new RateLimiterProperties());
    }

    public DistributedRateLimitGatewayFilterFactory(RateLimiterDispatcher rateLimiterDispatcher,
                                                   PolicyCache policyCache,
                                                   RequestContextResolver contextResolver,
                                                   RateLimitResponseHandler responseHandler,
                                                   Optional<RateLimitMetrics> metrics) {
        this(rateLimiterDispatcher, policyCache, contextResolver, responseHandler,
                metrics, new RateLimiterProperties());
    }

    @Autowired
    public DistributedRateLimitGatewayFilterFactory(RateLimiterDispatcher rateLimiterDispatcher,
                                                   PolicyCache policyCache,
                                                   RequestContextResolver contextResolver,
                                                   RateLimitResponseHandler responseHandler,
                                                   Optional<RateLimitMetrics> metrics,
                                                   RateLimiterProperties properties) {
        super(Config.class);
        this.metrics = metrics.orElse(null);
        this.rateLimiterDispatcher = Objects.requireNonNull(rateLimiterDispatcher, "rateLimiterDispatcher must not be null");
        this.policyCache = Objects.requireNonNull(policyCache, "policyCache must not be null");
        this.contextResolver = Objects.requireNonNull(contextResolver, "contextResolver must not be null");
        this.responseHandler = Objects.requireNonNull(responseHandler, "responseHandler must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public List<String> shortcutFieldOrder() {
        return Arrays.asList("dualLayer", "appendHeaders", "permitCost");
    }

    @Override
    public GatewayFilter apply(Config config) {
        return (exchange, chain) -> {
            RequestContext context = contextResolver.resolve(exchange, config.getPermitCost());
            String rawTenantId = context.tenantId();
            String userId = safeUserId(context.userId());
            int cost = context.tokensRequested();

            boolean isKnownTenant = policyCache.contains(rawTenantId);
            String effectiveTenant = isKnownTenant ? rawTenantId : "default";
            RateLimitRule userRule = policyCache.resolve(rawTenantId);
            RateLimitRule tenantRule = scaleForTenant(userRule);

            String tenantKey = "rl:{" + effectiveTenant + "}:t";
            String userKey = "rl:{" + effectiveTenant + "}:u:" + userId;

            return timed(userRule, rateLimiterDispatcher.tryAcquire(userKey, userRule, cost))
                    .flatMap(userDecision -> {
                        if (userDecision.serviceUnavailable()) {
                            record(rawTenantId, isKnownTenant, userDecision);
                            return responseHandler.writeServiceUnavailableResponse(exchange, userDecision);
                        }

                        if (!userDecision.allowed()) {
                            record(rawTenantId, isKnownTenant, userDecision);
                            // Denied at the user layer: the tenant bucket is never touched.
                            return responseHandler.writeTooManyRequestsResponse(
                                    exchange, isKnownTenant ? rawTenantId : null, userRule, userDecision);
                        }

                        if (!config.isDualLayer()) {
                            record(rawTenantId, isKnownTenant, userDecision);
                            if (config.isAppendHeaders()) {
                                responseHandler.appendRateLimitHeaders(exchange.getResponse(), userRule, userDecision);
                            }
                            return chain.filter(exchange);
                        }

                        return timed(tenantRule, rateLimiterDispatcher.tryAcquire(tenantKey, tenantRule, cost))
                                .flatMap(tenantDecision -> {
                                    if (tenantDecision.serviceUnavailable()) {
                                        record(rawTenantId, isKnownTenant, tenantDecision);
                                        return responseHandler.writeServiceUnavailableResponse(exchange, tenantDecision);
                                    }

                                    RateLimitDecision combined = combineDecisions(tenantDecision, userDecision);
                                    record(rawTenantId, isKnownTenant, combined);

                                    if (combined.allowed()) {
                                        if (config.isAppendHeaders()) {
                                            responseHandler.appendRateLimitHeaders(exchange.getResponse(), userRule, combined);
                                        }
                                        return chain.filter(exchange);
                                    }
                                    return responseHandler.writeTooManyRequestsResponse(
                                            exchange, isKnownTenant ? rawTenantId : null, userRule, combined);
                                });
                    });
        };
    }

    /** Copy of the rule with its capacity scaled for the shared tenant bucket. */
    private RateLimitRule scaleForTenant(RateLimitRule rule) {
        int m = properties.getTenantCapacityMultiplier();
        if (m == 1) {
            return rule;
        }
        return new RateLimitRule(
                rule.tenantId(),
                rule.algorithm(),
                saturatingMultiply(rule.capacity(), m),
                rule.refillPerSecond() * m,
                rule.window(),
                saturatingMultiply(rule.windowLimit(), m),
                rule.fallbackStrategy());
    }

    private static long saturatingMultiply(long value, int factor) {
        return value > Long.MAX_VALUE / factor ? Long.MAX_VALUE : value * factor;
    }

    /** Keeps Redis keys bounded: long identifiers are replaced by a 128-bit SHA-256 prefix. */
    static String safeUserId(String id) {
        if (id.length() <= 64) {
            return id;
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(id.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private Mono<RateLimitDecision> timed(RateLimitRule rule, Mono<RateLimitDecision> source) {
        return metrics == null ? source : metrics.time(rule.algorithm(), source);
    }

    private void record(String tenantId, boolean hasExplicitPolicy, RateLimitDecision decision) {
        if (metrics != null) {
            metrics.recordDecision(tenantId, hasExplicitPolicy, decision);
        }
    }

    private RateLimitDecision combineDecisions(RateLimitDecision tenantDecision, RateLimitDecision userDecision) {
        return new RateLimitDecision(
                tenantDecision.allowed() && userDecision.allowed(),
                Math.min(tenantDecision.remaining(), userDecision.remaining()),
                Math.max(tenantDecision.retryAfterMillis(), userDecision.retryAfterMillis()),
                Math.min(tenantDecision.limit(), userDecision.limit()),
                tenantDecision.degraded() || userDecision.degraded(),
                tenantDecision.serviceUnavailable() || userDecision.serviceUnavailable());
    }

    /** Filter configuration model. */
    public static class Config {
        private boolean dualLayer = true;
        private boolean appendHeaders = true;
        private int permitCost = 1;

        public boolean isDualLayer() { return dualLayer; }
        public Config setDualLayer(boolean dualLayer) { this.dualLayer = dualLayer; return this; }
        public boolean isAppendHeaders() { return appendHeaders; }
        public Config setAppendHeaders(boolean appendHeaders) { this.appendHeaders = appendHeaders; return this; }
        public int getPermitCost() { return permitCost; }
        public Config setPermitCost(int permitCost) { this.permitCost = Math.max(1, permitCost); return this; }
    }
}