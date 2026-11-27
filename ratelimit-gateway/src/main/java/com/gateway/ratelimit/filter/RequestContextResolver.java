package com.gateway.ratelimit.filter;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.model.RequestContext;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;

import java.net.InetSocketAddress;
import java.util.Objects;

/**
 * Extracts and normalizes client context (tenant, user/API-key, route) from incoming gateway exchanges.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>Client IP Resolution:</b> Uses direct remote socket address by default. If {@code rl.trust-forwarded-for} is enabled,
 *       extracts the first IP from {@code X-Forwarded-For}.</li>
 *   <li><b>Fixed Permit Cost:</b> Client inputs cannot dictate token costs; permits are strictly determined by route configuration.</li>
 * </ul>
 */
@Component
public class RequestContextResolver {

    public static final String HEADER_TENANT_ID = "X-Tenant-Id";
    public static final String HEADER_API_KEY = "X-API-Key";
    public static final String HEADER_USER_ID = "X-User-Id";
    public static final String HEADER_FORWARDED_FOR = "X-Forwarded-For";

    public static final String DEFAULT_TENANT = "default";
    public static final String DEFAULT_ANONYMOUS = "anonymous";
    public static final String DEFAULT_ROUTE = "default-route";

    private final RateLimiterProperties properties;

    public RequestContextResolver(RateLimiterProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    /**
     * Resolves the request context from the server exchange.
     *
     * @param exchange Reactive server web exchange
     * @param permitCost Fixed route-level configured permit cost (typically 1)
     * @return Resolved immutable {@link RequestContext}
     */
    public RequestContext resolve(ServerWebExchange exchange, int permitCost) {
        ServerHttpRequest request = exchange.getRequest();

        // 1. Resolve Tenant ID
        String tenantId = request.getHeaders().getFirst(HEADER_TENANT_ID);
        if (tenantId == null || tenantId.isBlank()) {
            tenantId = request.getQueryParams().getFirst("tenantId");
        }
        if (tenantId == null || tenantId.isBlank()) {
            tenantId = DEFAULT_TENANT;
        }
        tenantId = tenantId.trim();

        // 2. Resolve User / API Key / Client IP
        String userId = request.getHeaders().getFirst(HEADER_API_KEY);
        if (userId == null || userId.isBlank()) {
            userId = request.getHeaders().getFirst(HEADER_USER_ID);
        }
        if (userId == null || userId.isBlank()) {
            userId = request.getQueryParams().getFirst("apiKey");
        }

        // If not authenticated by API Key/User-Id, resolve IP
        if (userId == null || userId.isBlank()) {
            if (properties.isTrustForwardedFor()) {
                String xff = request.getHeaders().getFirst(HEADER_FORWARDED_FOR);
                if (xff != null && !xff.isBlank()) {
                    String[] parts = xff.split(",");
                    if (parts.length > 0 && !parts[0].isBlank()) {
                        userId = parts[0].trim();
                    }
                }
            }
        }

        if (userId == null || userId.isBlank()) {
            InetSocketAddress remoteAddress = request.getRemoteAddress();
            if (remoteAddress != null && remoteAddress.getAddress() != null) {
                userId = remoteAddress.getAddress().getHostAddress();
            } else {
                userId = DEFAULT_ANONYMOUS;
            }
        }
        userId = userId.trim();

        // 3. Resolve Route ID
        String routeId = DEFAULT_ROUTE;
        Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
        if (route != null && route.getId() != null) {
            routeId = route.getId();
        }

        return new RequestContext(tenantId, userId, routeId, Math.max(1, permitCost));
    }

    public RequestContext resolve(ServerWebExchange exchange) {
        return resolve(exchange, 1);
    }

    /**
     * Must be an integer between 1 and 100.
     *
     * @throws IllegalArgumentException if the cost header is malformed or out of bounds (<= 0 or > 100)
     */

}
