package com.gateway.ratelimit.core.model;

/**
 * Encapsulates the resolved identity and context of an incoming HTTP request.
 *
 * <p>Design Decision: Kept clean and decoupled from Spring WebFlux ServerWebExchange
 * so that rate limiting policies and core evaluation logic can be unit-tested
 * without mocking complex web framework abstractions.
 *
 * @param tenantId        Tenant identifier extracted from headers or subdomain
 * @param userId          Client / API Key / User identifier
 * @param routeId         Gateway Route ID
 * @param tokensRequested Number of tokens requested (typically 1 for standard calls)
 */
public record RequestContext(
        String tenantId,
        String userId,
        String routeId,
        int tokensRequested
) {

    public RequestContext {
        if (tokensRequested <= 0) {
            tokensRequested = 1;
        }
    }

    public static RequestContext of(String tenantId, String userId, String routeId) {
        return new RequestContext(tenantId, userId, routeId, 1);
    }

    public static RequestContext of(String tenantId, String userId, String routeId, int tokensRequested) {
        return new RequestContext(tenantId, userId, routeId, tokensRequested);
    }
}
