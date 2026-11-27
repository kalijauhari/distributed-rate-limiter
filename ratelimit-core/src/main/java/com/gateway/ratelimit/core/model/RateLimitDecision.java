package com.gateway.ratelimit.core.model;

/**
 * Immutable evaluation result produced by a rate limiter.
 *
 * <p>Design Decision: Encapsulates all information necessary for the API gateway to
 * formulate standard HTTP rate limit headers (RFC 6585 and RFC rate-limit draft headers:
 * {@code X-RateLimit-Limit}, {@code X-RateLimit-Remaining}, {@code X-RateLimit-Degraded}, {@code Retry-After}).
 *
 * @param allowed            Whether the request is permitted to proceed
 * @param remaining          Estimated remaining token or request quota (-1 when degraded/omitted)
 * @param retryAfterMillis   Milliseconds until enough quota refills or the window resets (0 if allowed)
 * @param limit              Effective configured limit
 * @param degraded           Whether this decision was made in degraded/fail-open mode
 * @param serviceUnavailable Whether this decision represents a fail-closed 503 outage rejection
 */
public record RateLimitDecision(
        boolean allowed,
        long remaining,
        long retryAfterMillis,
        long limit,
        boolean degraded,
        boolean serviceUnavailable
) {

    /**
     * Standard constructor for backwards compatibility without resilience flags.
     */
    public RateLimitDecision(boolean allowed, long remaining, long retryAfterMillis, long limit) {
        this(allowed, remaining, retryAfterMillis, limit, false, false);
    }

    /**
     * Factory for an allowed decision.
     *
     * @param remaining Remaining available tokens/quota
     * @param limit     Max capacity or window limit
     * @return Allowed RateLimitDecision
     */
    public static RateLimitDecision allowed(long remaining, long limit) {
        return new RateLimitDecision(true, Math.max(0, remaining), 0L, limit, false, false);
    }

    /**
     * Factory for a degraded (FAIL_OPEN) allowed decision.
     * Sets degraded = true and remaining = -1 so X-RateLimit-Remaining is omitted and X-RateLimit-Degraded is set.
     */
    public static RateLimitDecision degraded(long limit) {
        return new RateLimitDecision(true, -1L, 0L, limit, true, false);
    }

    /**
     * Factory for a standard rate limit denial (HTTP 429).
     *
     * @param retryAfterMillis Milliseconds the client must wait before retrying
     * @param limit            Max capacity or window limit
     * @return Denied RateLimitDecision with remaining set to 0
     */
    public static RateLimitDecision denied(long retryAfterMillis, long limit) {
        return new RateLimitDecision(false, 0L, Math.max(0, retryAfterMillis), limit, false, false);
    }

    /**
     * Factory for a denied decision with explicit remaining quota (e.g. when tokens < requested permits).
     *
     * @param remaining        Current remaining tokens
     * @param retryAfterMillis Milliseconds the client must wait
     * @param limit            Max capacity or window limit
     * @return Denied RateLimitDecision
     */
    public static RateLimitDecision denied(long remaining, long retryAfterMillis, long limit) {
        return new RateLimitDecision(false, Math.max(0, remaining), Math.max(0, retryAfterMillis), limit, false, false);
    }

    /**
     * Factory for a fail-closed backend outage rejection (HTTP 503 Service Unavailable).
     *
     * @param retryAfterMillis Milliseconds client should wait before retrying backend
     * @param limit            Configured rule limit
     * @return Service Unavailable RateLimitDecision
     */
    public static RateLimitDecision serviceUnavailable(long retryAfterMillis, long limit) {
        return new RateLimitDecision(false, 0L, Math.max(0, retryAfterMillis), limit, false, true);
    }
}
