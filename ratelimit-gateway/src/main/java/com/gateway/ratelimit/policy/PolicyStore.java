package com.gateway.ratelimit.policy;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.gateway.ratelimit.core.model.RateLimitRule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Reactive data access layer managing tenant policies in Redis and broadcasting updates via Redis Pub/Sub.
 *
 * <p>Design Decision: Always executes persistent state mutations (HSET / HDEL) prior to publishing
 * update notifications, ensuring subscribers always read committed state.
 */
@Component
public class PolicyStore {

    private static final Logger log = LoggerFactory.getLogger(PolicyStore.class);

    public static final String POLICIES_HASH_KEY = "rl:policies";
    public static final String CONFIG_UPDATES_CHANNEL = "rl:config:updates";

    private final ReactiveStringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public PolicyStore(ReactiveStringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    /**
     * Persists a RateLimitRule into Redis and publishes an UPSERT event.
     */
    public Mono<Void> savePolicy(RateLimitRule rule) {
        Objects.requireNonNull(rule, "rule must not be null");
        String json;
        String eventJson;
        try {
            RateLimitRuleDto dto = RateLimitRuleDto.fromRule(rule);
            json = objectMapper.writeValueAsString(dto);
            eventJson = objectMapper.writeValueAsString(PolicyEvent.upsert(rule.tenantId()));
        } catch (JsonProcessingException e) {
            return Mono.error(new IllegalArgumentException("Failed to serialize policy rule to JSON", e));
        }

        return redisTemplate.opsForHash()
                .put(POLICIES_HASH_KEY, rule.tenantId(), json)
                .flatMap(success -> redisTemplate.convertAndSend(CONFIG_UPDATES_CHANNEL, eventJson))
                .then();
    }

    /**
     * Reads a single tenant policy from Redis.
     */
    public Mono<RateLimitRule> getPolicy(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            return Mono.empty();
        }

        return redisTemplate.opsForHash()
                .get(POLICIES_HASH_KEY, tenantId)
                .map(Object::toString)
                .flatMap(json -> {
                    try {
                        RateLimitRuleDto dto = objectMapper.readValue(json, RateLimitRuleDto.class);
                        return Mono.justOrEmpty(dto.toRule(tenantId));
                    } catch (Exception e) {
                        log.warn("Corrupt JSON in Redis policy for tenant: {}", tenantId, e);
                        return Mono.empty();
                    }
                });
    }

    /**
     * Deletes a tenant policy from Redis and publishes a DELETE event.
     */
    public Mono<Void> deletePolicy(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            return Mono.empty();
        }

        String eventJson;
        try {
            eventJson = objectMapper.writeValueAsString(PolicyEvent.delete(tenantId));
        } catch (JsonProcessingException e) {
            return Mono.error(new IllegalArgumentException("Failed to serialize delete event", e));
        }

        return redisTemplate.opsForHash()
                .remove(POLICIES_HASH_KEY, tenantId)
                .flatMap(count -> redisTemplate.convertAndSend(CONFIG_UPDATES_CHANNEL, eventJson))
                .then();
    }

    /**
     * Retrieves all tenant policies from Redis.
     */
    public Mono<Map<String, RateLimitRule>> getAllPolicies() {
        return redisTemplate.opsForHash()
                .entries(POLICIES_HASH_KEY)
                .collectMap(
                        entry -> entry.getKey().toString(),
                        entry -> {
                            try {
                                RateLimitRuleDto dto = objectMapper.readValue(entry.getValue().toString(), RateLimitRuleDto.class);
                                return dto.toRule(entry.getKey().toString());
                            } catch (Exception e) {
                                log.warn("Ignoring invalid policy JSON for tenant: {}", entry.getKey(), e);
                                return null;
                            }
                        }
                )
                .map(map -> {
                    Map<String, RateLimitRule> clean = new HashMap<>();
                    map.forEach((k, v) -> {
                        if (v != null) {
                            clean.put(k, v);
                        }
                    });
                    return clean;
                });
    }
}
