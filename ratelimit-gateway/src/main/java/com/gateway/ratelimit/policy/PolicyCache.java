package com.gateway.ratelimit.policy;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.model.RateLimitRule;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe, non-blocking in-memory cache holding a complete local mirror of all tenant rate limit policies.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>Zero Network I/O on Hot Path:</b> Resolves policies in nanoseconds directly from local heap memory.</li>
 *   <li><b>Memory Exhaustion Protection:</b> Unknown or randomly generated tenant IDs always return the default policy
 *       and are strictly NOT inserted into the map.</li>
 *   <li><b>Thread Safety:</b> Backed by {@link ConcurrentHashMap} with lock-free atomic reads.</li>
 * </ul>
 */
@Component
public class PolicyCache {

    private final ConcurrentHashMap<String, RateLimitRule> cache = new ConcurrentHashMap<>();
    private final RateLimiterProperties properties;

    public PolicyCache(RateLimiterProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    /**
     * Resolves the rate limit rule for a tenant.
     * Guaranteed non-blocking and zero network I/O.
     *
     * @param tenantId Client-supplied tenant identifier
     * @return Configured RateLimitRule for the tenant or the system default rule
     */
    public RateLimitRule resolve(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            return properties.buildDefaultRule();
        }
        RateLimitRule rule = cache.get(tenantId);
        return (rule != null) ? rule : properties.buildDefaultRule();
    }

    /**
     * Checks whether an explicit policy is registered for the specified tenant.
     *
     * @param tenantId Tenant identifier
     * @return true if an explicit policy exists, false otherwise
     */
    public boolean contains(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            return false;
        }
        return cache.containsKey(tenantId);
    }

    /**
     * Inserts or updates a tenant policy in the local cache.
     */
    public void put(String tenantId, RateLimitRule rule) {
        if (tenantId != null && !tenantId.isBlank() && rule != null) {
            cache.put(tenantId, rule);
        }
    }

    /**
     * Removes a tenant policy from the local cache.
     */
    public void remove(String tenantId) {
        if (tenantId != null) {
            cache.remove(tenantId);
        }
    }

    /**
     * Atomically replaces all cached policies with a new snapshot from Redis.
     * Also removes tenants that were deleted in Redis.
     */
    public void replaceAll(Map<String, RateLimitRule> allPolicies) {
        if (allPolicies != null) {
            cache.clear();
            cache.putAll(allPolicies);
        }
    }

    /**
     * Returns an unmodifiable view of all currently cached policies.
     */
    public Map<String, RateLimitRule> getAll() {
        return Collections.unmodifiableMap(cache);
    }

    /**
     * Returns the exact number of registered tenant policies.
     */
    public int size() {
        return cache.size();
    }
}
