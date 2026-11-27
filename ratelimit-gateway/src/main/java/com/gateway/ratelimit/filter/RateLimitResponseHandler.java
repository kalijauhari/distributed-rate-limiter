package com.gateway.ratelimit.filter;

import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Applies RFC-compliant rate limit headers and constructs structured 429 and 503 responses.
 *
 * <p>Standard Headers Added:
 * <ul>
 *   <li>{@code X-RateLimit-Limit}: Capacity / window limit configured for the tenant.</li>
 *   <li>{@code X-RateLimit-Remaining}: Remaining available tokens/permits across evaluated layers (omitted when degraded).</li>
 *   <li>{@code X-RateLimit-Degraded}: {@code true} when operating in FAIL_OPEN degraded mode.</li>
 *   <li>{@code X-RateLimit-Reset}: Unix epoch seconds when the limit resets or refills.</li>
 *   <li>{@code Retry-After}: Integer seconds the client must wait before retrying (on 429 / 503).</li>
 * </ul>
 */
@Component
public class RateLimitResponseHandler {

    public static final String HEADER_LIMIT = "X-RateLimit-Limit";
    public static final String HEADER_REMAINING = "X-RateLimit-Remaining";
    public static final String HEADER_RESET = "X-RateLimit-Reset";
    public static final String HEADER_DEGRADED = "X-RateLimit-Degraded";

    /**
     * Appends standard rate limiting headers to the outgoing response.
     * When operating in degraded mode, {@code X-RateLimit-Degraded: true} is set and
     * {@code X-RateLimit-Remaining} is omitted to prevent reporting false quota state.
     */
    public void appendRateLimitHeaders(ServerHttpResponse response, RateLimitRule rule, RateLimitDecision decision) {
        HttpHeaders headers = response.getHeaders();
        long limit = decision.limit() > 0 ? decision.limit() : rule.capacity();
        headers.set(HEADER_LIMIT, String.valueOf(limit));

        if (decision.degraded()) {
            headers.set(HEADER_DEGRADED, "true");
        } else {
            headers.set(HEADER_REMAINING, String.valueOf(Math.max(0, decision.remaining())));
            long resetEpoch = computeResetEpochSeconds(rule, decision);
            headers.set(HEADER_RESET, String.valueOf(resetEpoch));
        }
    }

    /**
     * Renders a 429 Too Many Requests response with standard headers and JSON payload.
     * Guaranteed non-blocking and terminates the gateway exchange.
     */
    public Mono<Void> writeTooManyRequestsResponse(ServerWebExchange exchange, String tenantId, RateLimitRule rule, RateLimitDecision decision) {
        ServerHttpResponse response = exchange.getResponse();
        response.setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);

        appendRateLimitHeaders(response, rule, decision);

        long retryAfterSec = Math.max(1L, (long) Math.ceil(decision.retryAfterMillis() / 1000.0));
        response.getHeaders().set(HttpHeaders.RETRY_AFTER, String.valueOf(retryAfterSec));

        String body;
        if (tenantId != null && !tenantId.isBlank()) {
            body = String.format(
                    "{\"error\":\"Too Many Requests\",\"message\":\"Rate limit exceeded. Try again in %d seconds.\",\"tenant\":\"%s\",\"retryAfterSeconds\":%d}",
                    retryAfterSec,
                    escapeJson(tenantId),
                    retryAfterSec
            );
        } else {
            body = String.format(
                    "{\"error\":\"Too Many Requests\",\"message\":\"Rate limit exceeded. Try again in %d seconds.\",\"retryAfterSeconds\":%d}",
                    retryAfterSec,
                    retryAfterSec
            );
        }

        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        return response.writeWith(Mono.just(buffer));
    }

    /**
     * Renders an HTTP 503 Service Unavailable response with Retry-After header and JSON payload
     * when the rate limiter is unavailable and FAIL_CLOSED is configured.
     */
    public Mono<Void> writeServiceUnavailableResponse(ServerWebExchange exchange, RateLimitDecision decision) {
        ServerHttpResponse response = exchange.getResponse();
        response.setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);

        long retryAfterSec = Math.max(1L, (long) Math.ceil(decision.retryAfterMillis() / 1000.0));
        response.getHeaders().set(HttpHeaders.RETRY_AFTER, String.valueOf(retryAfterSec));

        String body = String.format(
                "{\"error\":\"Rate limiter unavailable\",\"retryAfterSeconds\":%d}",
                retryAfterSec
        );

        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        return response.writeWith(Mono.just(buffer));
    }

    public long computeResetEpochSeconds(RateLimitRule rule, RateLimitDecision decision) {
        long now = Instant.now().getEpochSecond();
        if (decision.retryAfterMillis() > 0) {
            return now + Math.max(1, (decision.retryAfterMillis() + 999) / 1000);
        }
        long windowSec = (rule.window() != null && !rule.window().isZero()) ? rule.window().toSeconds() : 1;
        return now + Math.max(1, windowSec);
    }

    private String escapeJson(String input) {
        if (input == null) return "";
        return input.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
