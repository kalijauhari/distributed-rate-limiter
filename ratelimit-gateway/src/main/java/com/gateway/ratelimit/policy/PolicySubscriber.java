package com.gateway.ratelimit.policy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.model.RateLimitRule;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * Listens to Redis Pub/Sub policy invalidation events and schedules periodic full cache reconciliations.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>Fault Tolerant Subscription:</b> Malformed messages are logged and discarded without terminating the reactive stream.</li>
 *   <li><b>Exponential Backoff Reconnect:</b> Automatically reconnects on Redis disconnections with backoff and triggers a full resync on each reconnection.</li>
 *   <li><b>Anti-Entropy Periodic Reconciliation:</b> Reconciles local cache against {@code HGETALL} every N seconds to recover from missed pub/sub messages.</li>
 * </ul>
 */
@Component
public class PolicySubscriber {

    private static final Logger log = LoggerFactory.getLogger(PolicySubscriber.class);

    private final ReactiveRedisConnectionFactory connectionFactory;
    private final PolicyStore policyStore;
    private final PolicyCache policyCache;
    private final RateLimiterProperties properties;
    private final ObjectMapper objectMapper;

    private ReactiveRedisMessageListenerContainer listenerContainer;
    private Disposable subscriptionDisposable;
    private Disposable periodicResyncDisposable;

    public PolicySubscriber(
            ReactiveRedisConnectionFactory connectionFactory,
            PolicyStore policyStore,
            PolicyCache policyCache,
            RateLimiterProperties properties,
            ObjectMapper objectMapper
    ) {
        this.connectionFactory = Objects.requireNonNull(connectionFactory, "connectionFactory must not be null");
        this.policyStore = Objects.requireNonNull(policyStore, "policyStore must not be null");
        this.policyCache = Objects.requireNonNull(policyCache, "policyCache must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    @PostConstruct
    public void start() {
        try {
            this.listenerContainer = new ReactiveRedisMessageListenerContainer(connectionFactory);

            // Subscribe to update notifications with resilient reconnect and resync
            this.subscriptionDisposable = listenerContainer.receive(ChannelTopic.of(PolicyStore.CONFIG_UPDATES_CHANNEL))
                    .doOnSubscribe(s -> log.info("Subscribed to Redis config updates channel: {}", PolicyStore.CONFIG_UPDATES_CHANNEL))
                    .flatMap(message -> handleMessage(message.getMessage()), 16)
                    .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofMillis(200))
                            .maxBackoff(Duration.ofSeconds(5))
                            .doBeforeRetry(retrySignal -> {
                                log.warn("Redis pub/sub connection lost. Reconnecting (attempt {})...", retrySignal.totalRetries());
                                // Trigger full reconciliation upon reconnect
                                syncAllFromStore().subscribe(
                                        null,
                                        err -> log.warn("Resync on reconnect failed: {}", err.getMessage())
                                );
                            }))
                    .subscribe(
                            null,
                            error -> log.error("Fatal error in PolicySubscriber listener stream", error)
                    );
        } catch (Exception e) {
            log.warn("Unable to start Redis message listener container on startup ({}), relying on fallback defaults", e.getMessage());
        }

        // Schedule periodic full reconciliation
        int intervalSeconds = Math.max(1, properties.getConfig().getResyncIntervalSeconds());
        this.periodicResyncDisposable = Flux.interval(Duration.ofSeconds(intervalSeconds))
                .flatMap(tick -> syncAllFromStore().onErrorResume(e -> {
                    log.warn("Periodic policy resync failed: {}", e.getMessage());
                    return Mono.empty();
                }))
                .subscribe();
    }

        /** Fires before lifecycle beans (including the Lettuce factory) are stopped. */
    @EventListener(ContextClosedEvent.class)
    public void onContextClosing() {
        stop();
    }

    @PreDestroy
    public void stop() {
        if (subscriptionDisposable != null && !subscriptionDisposable.isDisposed()) {
            subscriptionDisposable.dispose();
        }
        if (periodicResyncDisposable != null && !periodicResyncDisposable.isDisposed()) {
            periodicResyncDisposable.dispose();
        }
        if (listenerContainer != null) {
            listenerContainer.destroy();
            listenerContainer = null;
        }
    }

    private Mono<Void> handleMessage(String messageBody) {
        return Mono.fromRunnable(() -> {
            try {
                PolicyEvent event = objectMapper.readValue(messageBody, PolicyEvent.class);
                if (PolicyEvent.OP_DELETE.equalsIgnoreCase(event.op())) {
                    policyCache.remove(event.tenantId());
                    log.debug("Evicted tenant policy from local cache: {}", event.tenantId());
                } else if (PolicyEvent.OP_UPSERT.equalsIgnoreCase(event.op())) {
                    policyStore.getPolicy(event.tenantId())
                            .subscribe(
                                    rule -> {
                                        policyCache.put(event.tenantId(), rule);
                                        log.debug("Updated local cache for tenant: {}", event.tenantId());
                                    },
                                    err -> log.warn("Failed to reload policy for tenant {}: {}", event.tenantId(), err.getMessage())
                            );
                }
            } catch (Exception e) {
                log.warn("Ignoring malformed policy update message: '{}'", messageBody, e);
            }
        });
    }

    /**
     * Executes a full cache reconciliation from the primary Redis store.
     */
    public Mono<Void> syncAllFromStore() {
        return policyStore.getAllPolicies()
                .doOnNext(policies -> {
                    policyCache.replaceAll(policies);
                    log.debug("Successfully reconciled {} tenant policies from Redis into local cache", policies.size());
                })
                .then();
    }
}
