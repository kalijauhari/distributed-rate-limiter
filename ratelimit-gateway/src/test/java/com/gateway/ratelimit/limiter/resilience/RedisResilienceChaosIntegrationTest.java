package com.gateway.ratelimit.limiter.resilience;

import com.gateway.ratelimit.config.ReactiveRedisConfig;
import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.config.ResilienceConfig;
import com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitDecision;
import com.gateway.ratelimit.core.model.RateLimitRule;
import com.gateway.ratelimit.limiter.RateLimiterDispatcher;
import com.gateway.ratelimit.limiter.redis.RedisScriptRegistry;
import com.gateway.ratelimit.limiter.redis.RedisSlidingWindowRateLimiter;
import com.gateway.ratelimit.limiter.redis.RedisTokenBucketRateLimiter;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreaker.StateTransition;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Chaos tests against a real Redis container reached through a real Toxiproxy container.
 * Uses the production {@link ResilienceConfig#buildCircuitBreakerConfig} and {@link ReactiveRedisConfig}.
 * Skipped automatically when Docker is unavailable.
 */
@Testcontainers
@DisplayName("Integration Tests: Real Redis + Toxiproxy Chaos Suite")
class RedisResilienceChaosIntegrationTest {

    private static final Network NETWORK = Network.newNetwork();

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withNetwork(NETWORK)
            .withNetworkAliases("chaos-redis")
            .withExposedPorts(6379);

    @Container
    static final ToxiproxyContainer TOXIPROXY =
            new ToxiproxyContainer(DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.5.0")).withNetwork(NETWORK);

    private static ToxiproxyContainer.ContainerProxy containerProxy;
    private static ToxiproxyClient toxiClient;
    private static Proxy proxy;

    private LettuceConnectionFactory connectionFactory;
    private CircuitBreaker circuitBreaker;
    private RateLimiterDispatcher dispatcher;
    private List<StateTransition> transitions;

    @BeforeAll
    static void initProxy() throws Exception {
        containerProxy = TOXIPROXY.getProxy(REDIS, 6379);
        toxiClient = new ToxiproxyClient(TOXIPROXY.getHost(), TOXIPROXY.getControlPort());
        proxy = toxiClient.getProxy(containerProxy.getName());
    }

    @AfterAll
    static void closeNetwork() {
        NETWORK.close();
    }

    @BeforeEach
    void setUp() throws Exception {
        toxiClient.reset(); // enables proxy, removes toxics

        RateLimiterProperties properties = new RateLimiterProperties();
        properties.setRedisTimeout(Duration.ofMillis(20));
        properties.getFallback().setInstanceCount(1);
        properties.getCircuitBreaker().setWaitDurationInOpenState(Duration.ofMillis(300));

        connectionFactory = (LettuceConnectionFactory) new ReactiveRedisConfig().reactiveRedisConnectionFactory(
                containerProxy.getContainerIpAddress(), containerProxy.getProxyPort(), Duration.ofMillis(100), properties);
        ReactiveStringRedisTemplate template = new ReactiveStringRedisTemplate(connectionFactory);
        RedisScriptRegistry scripts = new RedisScriptRegistry();

        circuitBreaker = CircuitBreakerRegistry.of(ResilienceConfig.buildCircuitBreakerConfig(properties))
                .circuitBreaker("chaos-" + System.nanoTime());
        transitions = new CopyOnWriteArrayList<>();
        circuitBreaker.getEventPublisher().onStateTransition(e -> transitions.add(e.getStateTransition()));

        dispatcher = new RateLimiterDispatcher(
                new RedisTokenBucketRateLimiter(template, scripts.tokenBucketScript()),
                new RedisSlidingWindowRateLimiter(template, scripts.slidingWindowScript()),
                new LocalInMemoryRateLimiter(),
                circuitBreaker,
                properties,
                Optional.empty());

        // Warm connection and Lua script cache while healthy
        await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            RateLimitDecision warm = acquire(tokenBucket("warmup", 1000, FallbackStrategy.FAIL_CLOSED));
            assertThat(warm.allowed()).isTrue();
            assertThat(warm.degraded()).isFalse();
        });

        // Failed warmup attempts count against the breaker; start every test clean
        circuitBreaker.reset();
        transitions.clear();
    }
    

    @AfterEach
    void tearDown() {
        connectionFactory.destroy();
    }

    @Test
    @DisplayName("Latency above the Redis timeout opens the circuit")
    void latencyAboveTimeoutOpensCircuit() throws Exception {
        proxy.toxics().latency("slow", ToxicDirection.DOWNSTREAM, 200);
        RateLimitRule rule = tokenBucket("latency", 100, FallbackStrategy.FAIL_OPEN);

        for (int i = 0; i < 20 && circuitBreaker.getState() != CircuitBreaker.State.OPEN; i++) {
            RateLimitDecision decision = acquire(rule);
            assertThat(decision.allowed()).isTrue();
            assertThat(decision.degraded()).isTrue();
        }

        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @ParameterizedTest(name = "outage with {0}")
    @EnumSource(FallbackStrategy.class)
    @DisplayName("Outage (proxy disabled) is handled by every fallback strategy")
    void outageHandledByAllStrategies(FallbackStrategy strategy) throws Exception {
        proxy.disable();

        for (RateLimitRule rule : List.of(tokenBucket("outage-" + strategy, 5, strategy),
                slidingWindow("outage-sw-" + strategy, 5, strategy))) {
            switch (strategy) {
                case FAIL_OPEN -> {
                    RateLimitDecision d = acquire(rule);
                    assertThat(d.allowed()).isTrue();
                    assertThat(d.degraded()).isTrue();
                }
                case FAIL_CLOSED -> {
                    RateLimitDecision d = acquire(rule);
                    assertThat(d.allowed()).isFalse();
                    assertThat(d.serviceUnavailable()).isTrue();
                }
                case LOCAL_FALLBACK -> {
                    for (int i = 0; i < 5; i++) {
                        RateLimitDecision d = acquire(rule);
                        assertThat(d.allowed()).isTrue();
                        assertThat(d.degraded()).isFalse();
                    }
                    RateLimitDecision denied = acquire(rule);
                    assertThat(denied.allowed()).isFalse();
                    assertThat(denied.serviceUnavailable()).isFalse();
                }
            }
        }
    }

    @Test
    @DisplayName("Recovery: OPEN -> HALF_OPEN -> CLOSED and Redis enforcement resumes")
    void recoveryClosesCircuitAndResumesEnforcement() throws Exception {
        proxy.disable();
        RateLimitRule trip = tokenBucket("trip", 100, FallbackStrategy.FAIL_OPEN);
        for (int i = 0; i < 10; i++) {
            acquire(trip);
        }
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        proxy.enable();

        RateLimitRule probe = tokenBucket("probe", 1000, FallbackStrategy.FAIL_OPEN);
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
            for (int i = 0; i < 3; i++) {
                acquire(probe);
            }
            assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        });

        assertThat(transitions).contains(StateTransition.CLOSED_TO_OPEN,
                StateTransition.OPEN_TO_HALF_OPEN, StateTransition.HALF_OPEN_TO_CLOSED);

        // Enforcement is back: FAIL_CLOSED so a degraded/fallback answer could not mask a failure
        for (RateLimitRule rule : List.of(tokenBucket("resume-tb", 3, FallbackStrategy.FAIL_CLOSED),
                slidingWindow("resume-sw", 3, FallbackStrategy.FAIL_CLOSED))) {
            for (int i = 0; i < 3; i++) {
                RateLimitDecision d = acquire(rule);
                assertThat(d.allowed()).isTrue();
                assertThat(d.degraded()).isFalse();
            }
            RateLimitDecision denied = acquire(rule);
            assertThat(denied.allowed()).isFalse();
            assertThat(denied.serviceUnavailable()).isFalse();
        }
    }

    private RateLimitDecision acquire(RateLimitRule rule) {
        return dispatcher.tryAcquire("rl:{" + rule.tenantId() + "}:u:chaos", rule, 1).block(Duration.ofSeconds(5));
    }

    private static RateLimitRule tokenBucket(String tenant, long capacity, FallbackStrategy strategy) {
        return RateLimitRule.tokenBucket(tenant, capacity, 0.001, strategy);
    }

    private static RateLimitRule slidingWindow(String tenant, long limit, FallbackStrategy strategy) {
        return RateLimitRule.slidingWindow(tenant, limit, Duration.ofMinutes(10), strategy);
    }
}
