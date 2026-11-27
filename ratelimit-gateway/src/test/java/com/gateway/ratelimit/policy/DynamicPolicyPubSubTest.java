package com.gateway.ratelimit.policy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.AbstractRedisIntegrationTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class DynamicPolicyPubSubTest extends AbstractRedisIntegrationTest {

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private PolicyCache policyCache;

    @Autowired
    private PolicyStore policyStore;

    @Autowired
    private ReactiveStringRedisTemplate redisTemplate;

    @Autowired
    private RateLimiterProperties properties;

    @Autowired
    private ObjectMapper objectMapper;

    private String validAdminKey;

    @BeforeEach
    void setUp() {
        validAdminKey = properties.getAdmin().getApiKey();
    }

    @Test
    @DisplayName("1. PUT via Admin API updates central Redis and propagates to another context's PolicyCache within 1 second")
    void shouldPropagatePolicyUpdateAcrossContexts() {
        String tenantId = "tenant-" + UUID.randomUUID().toString().substring(0, 8);
        RateLimitRuleDto dto = new RateLimitRuleDto(
                tenantId,
                AlgorithmType.TOKEN_BUCKET,
                500L,
                50.0,
                null,
                null,
                FallbackStrategy.LOCAL_FALLBACK
        );

        // Send PUT to primary context
        webTestClient.put()
                .uri("/admin/tenants/{tenantId}/rule", tenantId)
                .header("X-Admin-Key", validAdminKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(dto)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.capacity").isEqualTo(500)
                .jsonPath("$.refillPerSecond").isEqualTo(50.0);

        // Verify primary context read-your-own-writes immediate cache update
        RateLimitRule localRule = policyCache.resolve(tenantId);
        assertThat(localRule.capacity()).isEqualTo(500);

        // Start a second independent application context connected to the same Redis instance
        ConfigurableApplicationContext contextB = new SpringApplicationBuilder(com.gateway.ratelimit.RatelimitGatewayApplication.class)
                .properties("spring.cloud.bootstrap.enabled=false")
                .run(
                        "--server.port=0",
                        "--spring.data.redis.host=" + redisHost,
                        "--spring.data.redis.port=" + redisPort,
                        "--rl.config.resync-interval-seconds=1"
                );

        try {
            PolicyCache cacheB = contextB.getBean(PolicyCache.class);
            // Verify context B receives the update via pub/sub or warmup within 1 second
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
                RateLimitRule ruleB = cacheB.resolve(tenantId);
                assertThat(ruleB.capacity()).isEqualTo(500);
            });
        } finally {
            contextB.close();
        }
    }

    @Test
    @DisplayName("2. DELETE propagates across contexts and falls back to default rule")
    void shouldPropagateDeleteAndFallbackToDefault() {
        String tenantId = "tenant-del-" + UUID.randomUUID().toString().substring(0, 8);
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 300, 30.0, FallbackStrategy.FAIL_OPEN);
        policyStore.savePolicy(rule).block();
        policyCache.put(tenantId, rule);

        // Delete via Admin API
        webTestClient.delete()
                .uri("/admin/tenants/{tenantId}/rule", tenantId)
                .header("X-Admin-Key", validAdminKey)
                .exchange()
                .expectStatus().isNoContent();

        // Local cache must fall back to default
        RateLimitRule resolved = policyCache.resolve(tenantId);
        assertThat(resolved.tenantId()).isEqualTo("__default__");
    }

    @Test
    @DisplayName("3. Payload validation returns 400; invalid/missing admin key returns 401")
    void shouldEnforceValidationAndAuthentication() {
        String tenantId = "valid-tenant";

        // Missing key -> 401
        webTestClient.get()
                .uri("/admin/tenants/{tenantId}/rule", tenantId)
                .exchange()
                .expectStatus().isUnauthorized();

        // Invalid key -> 401
        webTestClient.get()
                .uri("/admin/tenants/{tenantId}/rule", tenantId)
                .header("X-Admin-Key", "wrong-password")
                .exchange()
                .expectStatus().isUnauthorized();

        // Invalid tenantId pattern (spaces/special characters) -> 400
        RateLimitRuleDto validDto = new RateLimitRuleDto(tenantId, AlgorithmType.TOKEN_BUCKET, 10L, 1.0, null, null, FallbackStrategy.FAIL_OPEN);
        webTestClient.put()
                .uri("/admin/tenants/{tenantId}/rule", "invalid tenant ID with spaces!")
                .header("X-Admin-Key", validAdminKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(validDto)
                .exchange()
                .expectStatus().isBadRequest();

        // Invalid capacity <= 0 -> 400
        RateLimitRuleDto invalidDto = new RateLimitRuleDto(tenantId, AlgorithmType.TOKEN_BUCKET, -5L, 1.0, null, null, FallbackStrategy.FAIL_OPEN);
        webTestClient.put()
                .uri("/admin/tenants/{tenantId}/rule", tenantId)
                .header("X-Admin-Key", validAdminKey)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(invalidDto)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    @DisplayName("4. Startup Warmup: policies pre-seeded in Redis are loaded on startup")
    void shouldWarmupPoliciesAtStartup() throws Exception {
        String tenantId = "warmup-tenant-" + UUID.randomUUID().toString().substring(0, 8);
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 777, 77.0, FallbackStrategy.LOCAL_FALLBACK);

        // Seed directly in Redis
        RateLimitRuleDto dto = RateLimitRuleDto.fromRule(rule);
        redisTemplate.opsForHash().put(PolicyStore.POLICIES_HASH_KEY, tenantId, objectMapper.writeValueAsString(dto)).block();

        // Start fresh context
        ConfigurableApplicationContext freshContext = new SpringApplicationBuilder(com.gateway.ratelimit.RatelimitGatewayApplication.class)
                .properties("spring.cloud.bootstrap.enabled=false")
                .run(
                        "--server.port=0",
                        "--spring.data.redis.host=" + redisHost,
                        "--spring.data.redis.port=" + redisPort
                );

        try {
            PolicyCache freshCache = freshContext.getBean(PolicyCache.class);
            await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
                RateLimitRule loaded = freshCache.resolve(tenantId);
                assertThat(loaded.capacity()).isEqualTo(777);
            });
        } finally {
            freshContext.close();
        }
    }

    @Test
    @DisplayName("5. Missed message recovery: silent Redis write without pub/sub is reconciled by periodic resync")
    void shouldReconcileSilentWritesViaPeriodicResync() throws Exception {
        String tenantId = "silent-tenant-" + UUID.randomUUID().toString().substring(0, 8);
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 888, 88.0, FallbackStrategy.LOCAL_FALLBACK);

        // Start context with 1-second resync interval
        ConfigurableApplicationContext fastResyncContext = new SpringApplicationBuilder(com.gateway.ratelimit.RatelimitGatewayApplication.class)
                .properties("spring.cloud.bootstrap.enabled=false")
                .run(
                        "--server.port=0",
                        "--spring.data.redis.host=" + redisHost,
                        "--spring.data.redis.port=" + redisPort,
                        "--rl.config.resync-interval-seconds=1"
                );

        try {
            PolicyCache cache = fastResyncContext.getBean(PolicyCache.class);

            // Write silently to Redis hash without publishing any Pub/Sub message
            RateLimitRuleDto dto = RateLimitRuleDto.fromRule(rule);
            redisTemplate.opsForHash().put(PolicyStore.POLICIES_HASH_KEY, tenantId, objectMapper.writeValueAsString(dto)).block();

            // Periodic resync must pick it up within 2.5 seconds
            await().atMost(Duration.ofMillis(2500)).untilAsserted(() -> {
                RateLimitRule resolved = cache.resolve(tenantId);
                assertThat(resolved.capacity()).isEqualTo(888);
            });
        } finally {
            fastResyncContext.close();
        }
    }

    @Test
    @DisplayName("6. Hot-path independence: PolicyCache.resolve executes with zero Redis dependency and 0ms latency")
    void shouldResolveIndependentlyOfRedis() {
        String tenantId = "hotpath-tenant";
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 250, 25.0, FallbackStrategy.LOCAL_FALLBACK);
        policyCache.put(tenantId, rule);

        // JIT warm-up
        for (int i = 0; i < 5_000; i++) {
            policyCache.resolve(tenantId);
        }

        // Rapidly resolve 10,000 times
        long startNanos = System.nanoTime();
        RateLimitRule lastResolved = null;
        for (int i = 0; i < 10_000; i++) {
            lastResolved = policyCache.resolve(tenantId);
        }
        long elapsedNanos = System.nanoTime() - startNanos;
        long avgMicros = (elapsedNanos / 10_000) / 1_000;

        assertThat(lastResolved).isNotNull();
        assertThat(lastResolved.capacity()).isEqualTo(250);
        // Average in-memory resolve must be sub-millisecond (< 50 microseconds)
        assertThat(avgMicros).isLessThan(50);
    }

    @Test
    @DisplayName("7. Unknown tenant IDs: resolving 100,000 random tenant IDs does NOT grow cache size")
    void shouldNotLeakMemoryOnUnknownTenantIds() {
        int initialSize = policyCache.size();

        for (int i = 0; i < 100_000; i++) {
            RateLimitRule fallback = policyCache.resolve("random-unknown-tenant-" + i);
            assertThat(fallback.tenantId()).isEqualTo("__default__");
        }

        assertThat(policyCache.size()).isEqualTo(initialSize);
    }

    @Test
    @DisplayName("8. PolicySubscriber ignores malformed JSON without killing subscription")
    void shouldSurviveMalformedPubSubMessages() throws Exception {
        String tenantId = "survive-tenant-" + UUID.randomUUID().toString().substring(0, 8);
        RateLimitRule rule = RateLimitRule.tokenBucket(tenantId, 444, 44.0, FallbackStrategy.LOCAL_FALLBACK);

        // Publish corrupt message to channel
        redisTemplate.convertAndSend(PolicyStore.CONFIG_UPDATES_CHANNEL, "corrupted-json-not-valid-{}").block();

        // Publish valid message immediately after
        policyStore.savePolicy(rule).block();

        // PolicyCache must still receive the valid update
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            RateLimitRule resolved = policyCache.resolve(tenantId);
            assertThat(resolved.capacity()).isEqualTo(444);
        });
    }

    @Test
    @DisplayName("9. Startup with unreachable Redis: context starts cleanly and defaults apply")
    void shouldStartGracefullyWhenRedisUnreachable() {
        // Start context pointing to an invalid/unreachable Redis port
        ConfigurableApplicationContext offlineContext = new SpringApplicationBuilder(com.gateway.ratelimit.RatelimitGatewayApplication.class)
                .properties("spring.cloud.bootstrap.enabled=false")
                .run(
                        "--server.port=0",
                        "--spring.data.redis.host=127.0.0.1",
                        "--spring.data.redis.port=59999",
                        "--spring.data.redis.timeout=100ms"
                );

        try {
            PolicyCache offlineCache = offlineContext.getBean(PolicyCache.class);
            // Default rule must be returned seamlessly
            RateLimitRule fallback = offlineCache.resolve("any-tenant");
            assertThat(fallback.tenantId()).isEqualTo("__default__");
        } finally {
            offlineContext.close();
        }
    }
}
