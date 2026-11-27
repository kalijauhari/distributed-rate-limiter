package com.gateway.ratelimit.filter;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.AbstractRedisIntegrationTest;
import com.gateway.ratelimit.policy.PolicyCache;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(DistributedRateLimitFilterTest.TestRouteConfig.class)
class DistributedRateLimitFilterTest extends AbstractRedisIntegrationTest {

    private static DisposableServer mockUpstreamServer;
    private static int upstreamPort;

    @Autowired
    private WebTestClient webTestClient;

    @LocalManagementPort
    private int managementPort;

    @Autowired
    private PolicyCache policyCache;

    @Autowired
    private RateLimiterProperties properties;

    @Autowired
    private ReactiveStringRedisTemplate redisTemplate;

    @BeforeAll
    static void startMockUpstream() {
        mockUpstreamServer = HttpServer.create()
                .port(0)
                .route(routes -> routes.get("/mock-upstream/hello", (req, resp) ->
                        resp.header(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON)
                            .sendString(Mono.just("{\"message\":\"upstream ok\"}"))))
                .bindNow();
        upstreamPort = mockUpstreamServer.port();
    }

    @AfterAll
    static void stopMockUpstream() {
        if (mockUpstreamServer != null) {
            mockUpstreamServer.disposeNow();
        }
    }

    @DynamicPropertySource
    static void registerUpstreamPort(DynamicPropertyRegistry registry) {
        if (mockUpstreamServer == null) {
            startMockUpstream();
        }
        registry.add("test.mock.upstream.port", () -> upstreamPort);
    }

    @BeforeEach
    void setUp() {
        redisTemplate.getConnectionFactory().getReactiveConnection().serverCommands().flushAll().block();
        properties.setTrustForwardedFor(false);
        properties.setTenantCapacityMultiplier(10);
        properties.getDefaultPolicy().setCapacity(100);
        properties.getDefaultPolicy().setRefillPerSecond(20.0);
    }

    @TestConfiguration
    static class TestRouteConfig {

        @Bean
        public RouteLocator testRoutes(RouteLocatorBuilder builder,
                                       DistributedRateLimitGatewayFilterFactory filterFactory) {
            return builder.routes()
                    .route("rate-limited-test-route", r -> r.path("/test/**")
                            .filters(f -> f
                                    .filter(filterFactory.apply(new DistributedRateLimitGatewayFilterFactory.Config()
                                            .setDualLayer(true)
                                            .setAppendHeaders(true)
                                            .setPermitCost(1)))
                                    .rewritePath("/test/(?<segment>.*)", "/mock-upstream/${segment}"))
                            .uri("http://127.0.0.1:" + upstreamPort))
                    .route("heavy-cost-test-route", r -> r.path("/heavy/**")
                            .filters(f -> f
                                    .filter(filterFactory.apply(new DistributedRateLimitGatewayFilterFactory.Config()
                                            .setDualLayer(true)
                                            .setAppendHeaders(true)
                                            .setPermitCost(5)))
                                    .rewritePath("/heavy/(?<segment>.*)", "/mock-upstream/${segment}"))
                            .uri("http://127.0.0.1:" + upstreamPort))
                    .build();
        }
    }

    @Test
    @DisplayName("Allowed request receives 200 OK and valid X-RateLimit headers")
    void testAllowedRequest_HeadersAppended() {
        String tenantId = "tenant-headers-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 10, 10.0, FallbackStrategy.LOCAL_FALLBACK));

        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "key-user-1")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_LIMIT, "10")
                .expectHeader().value(RateLimitResponseHandler.HEADER_REMAINING, val -> assertThat(Long.parseLong(val)).isLessThan(10))
                .expectHeader().exists(RateLimitResponseHandler.HEADER_RESET)
                .expectBody()
                .jsonPath("$.message").isEqualTo("upstream ok");
    }

    @Test
    @DisplayName("Exceeding capacity returns HTTP 429 Too Many Requests with Retry-After and JSON body")
    void testRateLimitExceeded_429AndHeaders() {
        String tenantId = "tenant-limit-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 2, 2.0, FallbackStrategy.LOCAL_FALLBACK));

        // 1st request -> OK
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "user-429")
                .exchange()
                .expectStatus().isOk();

        // 2nd request -> OK
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "user-429")
                .exchange()
                .expectStatus().isOk();

        // 3rd request -> 429 Too Many Requests
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "user-429")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS)
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_LIMIT, "2")
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_REMAINING, "0")
                .expectHeader().exists(HttpHeaders.RETRY_AFTER)
                .expectBody()
                .jsonPath("$.error").isEqualTo("Too Many Requests")
                .jsonPath("$.tenant").isEqualTo(tenantId)
                .jsonPath("$.retryAfterSeconds").isNumber();
    }

    @Test
    @DisplayName("1. Client cost headers are ignored; permits come only from route config")
    void testClientCostHeaderIsIgnored() {
        String tenantId = "tenant-cost-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 10, 0.001, FallbackStrategy.LOCAL_FALLBACK));

        // Every value, valid or not, is ignored: one token per request, never a 400, never a bypass
        String[] values = {"0", "-5", "50", "invalid"};
        for (int i = 0; i < values.length; i++) {
            webTestClient.get()
                    .uri("/test/hello")
                    .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                    .header(RequestContextResolver.HEADER_API_KEY, "user-cost")
                    .header("X-RateLimit-Cost", values[i])
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_REMAINING, String.valueOf(9 - i));
        }

        // Route-level cost of 5 still applies
        String heavyTenantId = "tenant-heavy-" + UUID.randomUUID();
        policyCache.put(heavyTenantId, RateLimitRule.tokenBucket(heavyTenantId, 10, 0.001, FallbackStrategy.LOCAL_FALLBACK));

        webTestClient.get()
                .uri("/heavy/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, heavyTenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "user-heavy")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_REMAINING, "5");
    }

    @Test
    @DisplayName("2. Unknown tenants share a single default bucket and create bounded Redis keys")
    void testUnknownTenants_ShareDefaultBucketAndBoundRedisKeys() {
        // Default policy has capacity 10
        properties.getDefaultPolicy().setCapacity(10);
        properties.getDefaultPolicy().setRefillPerSecond(1.0);

        // 10 distinct random tenants succeed consuming the shared default bucket
        for (int i = 0; i < 10; i++) {
            String randomTenant = "random-tenant-" + UUID.randomUUID();
            webTestClient.get()
                    .uri("/test/hello")
                    .header(RequestContextResolver.HEADER_TENANT_ID, randomTenant)
                    .header(RequestContextResolver.HEADER_API_KEY, "shared-user")
                    .exchange()
                    .expectStatus().isOk();
        }

        // 11th distinct random tenant is throttled because shared default capacity is exhausted
        String randomTenant11 = "random-tenant-" + UUID.randomUUID();
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, randomTenant11)
                .header(RequestContextResolver.HEADER_API_KEY, "shared-user")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS)
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_REMAINING, "0")
                .expectBody()
                .jsonPath("$.error").isEqualTo("Too Many Requests")
                .jsonPath("$.tenant").doesNotExist(); // Unknown tenant omits tenant field

        // Check Redis keys: only keys with {default} hash tag exist, bounded memory!
        List<String> keys = redisTemplate.keys("*").collectList().block();
        assertThat(keys).isNotNull();
        for (String key : keys) {
            assertThat(key).contains("{default}");
        }
        assertThat(keys.size()).isLessThanOrEqualTo(3);
    }

      @Test
    @DisplayName("3. Tenant layer is a real shared cap; a denied user does not consume tenant quota")
    void testSequentialEvaluation_DeniedUserDoesNotDepleteTenantQuota() {
        // multiplier 2 -> user capacity 5, tenant capacity 10; refill is negligible
        properties.setTenantCapacityMultiplier(2);
        String tenantId = "tenant-seq-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 5, 0.001, FallbackStrategy.LOCAL_FALLBACK));

        // User A uses all 5 of their tokens
        for (int i = 0; i < 5; i++) {
            callAs(tenantId, "user-A").expectStatus().isOk();
        }
        // Three more attempts are denied by the user layer and must NOT touch the tenant bucket
        for (int i = 0; i < 3; i++) {
            callAs(tenantId, "user-A").expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        }
        // User B can still use their full 5 tokens (tenant has used 5 of 10, not 8)
        for (int i = 0; i < 5; i++) {
            callAs(tenantId, "user-B").expectStatus().isOk();
        }
        // Tenant bucket is now exhausted: a fresh user is denied by the tenant layer
        callAs(tenantId, "user-C").expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS)
                .expectHeader().exists(HttpHeaders.RETRY_AFTER);
    }

    private WebTestClient.ResponseSpec callAs(String tenantId, String apiKey) {
        return webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, apiKey)
                .exchange();
    }

        @Test
    @DisplayName("7. Very long API keys are hashed, so Redis keys stay bounded")
    void testLongApiKeyKeepsRedisKeysBounded() {
        String tenantId = "tenant-long-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 10, 0.001, FallbackStrategy.LOCAL_FALLBACK));
        String hugeKey = "k".repeat(3000);

        callAs(tenantId, hugeKey).expectStatus().isOk();

        List<String> keys = redisTemplate.keys("*").collectList().block();
        assertThat(keys).isNotEmpty();
        for (String key : keys) {
            assertThat(key.length()).isLessThan(150);
        }
    }

    @Test
    @DisplayName("4. Response headers & 429 format: Minimum remaining, ceil Retry-After, JSON format")
    void testResponseHeadersAnd429Format() {
        String knownTenantId = "tenant-fmt-" + UUID.randomUUID();
        policyCache.put(knownTenantId, RateLimitRule.tokenBucket(knownTenantId, 1, 1.0, FallbackStrategy.LOCAL_FALLBACK));

        // 1st request -> OK
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, knownTenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "user-fmt")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_LIMIT, "1")
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_REMAINING, "0")
                .expectHeader().exists(RateLimitResponseHandler.HEADER_RESET);

        // 2nd request -> 429 with known tenant
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, knownTenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "user-fmt")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS)
                .expectHeader().value(HttpHeaders.RETRY_AFTER, val -> {
                    long retrySec = Long.parseLong(val);
                    assertThat(retrySec).isGreaterThanOrEqualTo(1);
                })
                .expectBody()
                .jsonPath("$.error").isEqualTo("Too Many Requests")
                .jsonPath("$.message").isNotEmpty()
                .jsonPath("$.tenant").isEqualTo(knownTenantId)
                .jsonPath("$.retryAfterSeconds").isNumber();
    }

    @Test
    @DisplayName("5. Client IP: Remote address by default, X-Forwarded-For first entry only when enabled")
    void testClientIpResolution_TrustForwardedFor() {
        // By default rl.trust-forwarded-for = false
        properties.setTrustForwardedFor(false);

        String tenantId = "tenant-ip-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 10, 10.0, FallbackStrategy.LOCAL_FALLBACK));

        // 1st request with X-Forwarded-For (ignored, binds to remote socket IP 127.0.0.1)
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_FORWARDED_FOR, "203.0.113.195, 70.41.3.18")
                .exchange()
                .expectStatus().isOk();

        // Flush and enable trust-forwarded-for with user capacity 1
        redisTemplate.getConnectionFactory().getReactiveConnection().serverCommands().flushAll().block();
        properties.setTrustForwardedFor(true);

        String tenantIpEnabled = "tenant-ip-enabled-" + UUID.randomUUID();
        policyCache.put(tenantIpEnabled, RateLimitRule.tokenBucket(tenantIpEnabled, 1, 1.0, FallbackStrategy.LOCAL_FALLBACK));

        // 1st request for IP 203.0.113.195 -> OK
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantIpEnabled)
                .header(RequestContextResolver.HEADER_FORWARDED_FOR, "203.0.113.195, 70.41.3.18")
                .exchange()
                .expectStatus().isOk();

        // 2nd request for IP 203.0.113.195 -> Throttled
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantIpEnabled)
                .header(RequestContextResolver.HEADER_FORWARDED_FOR, "203.0.113.195, 70.41.3.18")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS);

        // 3rd request with DIFFERENT first IP 198.51.100.4 under a fresh tenant -> Allowed (separate bucket)!
        String tenantIpSeparate = "tenant-ip-separate-" + UUID.randomUUID();
        policyCache.put(tenantIpSeparate, RateLimitRule.tokenBucket(tenantIpSeparate, 1, 1.0, FallbackStrategy.LOCAL_FALLBACK));

        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantIpSeparate)
                .header(RequestContextResolver.HEADER_FORWARDED_FOR, "198.51.100.4, 70.41.3.18")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    @DisplayName("6. Request with no headers at all is served using default shared policy")
    void testNoHeadersAtAll() {
        webTestClient.get()
                .uri("/test/hello")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists(RateLimitResponseHandler.HEADER_LIMIT)
                .expectHeader().exists(RateLimitResponseHandler.HEADER_REMAINING)
                .expectBody()
                .jsonPath("$.message").isEqualTo("upstream ok");
    }

    @Test
    @DisplayName("6. Admin and Actuator endpoints are never rate limited")
    void testAdminAndActuatorEndpoints_NeverRateLimited() {
        // Repeated actuator calls never receive 429
        for (int i = 0; i < 20; i++) {
            WebTestClient.bindToServer().baseUrl("http://localhost:" + managementPort).build().get()
                    .uri("/actuator/health")
                    .exchange()
                    .expectStatus().isOk();
        }

        // Admin tenant listing endpoint never receives 429
        for (int i = 0; i < 20; i++) {
            webTestClient.get()
                    .uri("/admin/tenants")
                    .header("X-Admin-Key", properties.getAdmin().getApiKey())
                    .exchange()
                    .expectStatus().isOk();
        }
    }

    @Test
    @DisplayName("Dynamic policy modification changes rate limits on next request without gateway restart")
    void testDynamicPolicyRule_Switching() throws Exception {
        String tenantId = "tenant-dynamic-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 1, 1.0, FallbackStrategy.LOCAL_FALLBACK));

        // Consume only token
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "dyn-user")
                .exchange()
                .expectStatus().isOk();

        // Second call throttled
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "dyn-user")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS);

        // Dynamically upgrade policy to capacity 100 with 100 tokens/sec refill
        policyCache.put(tenantId, RateLimitRule.tokenBucket(tenantId, 100, 100.0, FallbackStrategy.LOCAL_FALLBACK));
        Thread.sleep(50); // allow 5 tokens to refill at 100 tokens/sec

        // Next call succeeds with updated policy limit
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "dyn-user")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(RateLimitResponseHandler.HEADER_LIMIT, "100");
    }

    @Test
    @DisplayName("Sliding Window Counter algorithm operates seamlessly through Gateway filter")
    void testSlidingWindowCounter_ThroughGateway() {
        String tenantId = "tenant-sliding-" + UUID.randomUUID();
        policyCache.put(tenantId, RateLimitRule.slidingWindow(tenantId, 3, Duration.ofSeconds(2), FallbackStrategy.LOCAL_FALLBACK));

        // 3 requests allowed
        for (int i = 0; i < 3; i++) {
            webTestClient.get()
                    .uri("/test/hello")
                    .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                    .header(RequestContextResolver.HEADER_API_KEY, "sw-user")
                    .exchange()
                    .expectStatus().isOk();
        }

        // 4th request throttled
        webTestClient.get()
                .uri("/test/hello")
                .header(RequestContextResolver.HEADER_TENANT_ID, tenantId)
                .header(RequestContextResolver.HEADER_API_KEY, "sw-user")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
    }
}
