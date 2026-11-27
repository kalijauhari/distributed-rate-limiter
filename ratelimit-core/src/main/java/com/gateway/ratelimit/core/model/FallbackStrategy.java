package com.gateway.ratelimit.core.model;

/**
 * Strategy defining gateway behavior when the primary rate limiting backend (Redis)
 * is unavailable, times out, or has an open circuit breaker.
 */
public enum FallbackStrategy {
    /**
     * Fail Open: In the event of backend degradation, allow the request through.
     * Prioritizes availability over strict protection.
     */
    FAIL_OPEN,

    /**
     * Fail Closed: In the event of backend degradation, reject the request with HTTP 429.
     * Prioritizes backend service protection over availability.
     */
    FAIL_CLOSED,

    /**
     * Local In-Memory Fallback: Fall back to node-local in-memory token bucket rate limiting
     * to maintain local rate bounds during central store outages.
     */
    LOCAL_FALLBACK
}
