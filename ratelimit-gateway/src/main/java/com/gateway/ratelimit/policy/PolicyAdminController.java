package com.gateway.ratelimit.policy;

import com.gateway.ratelimit.config.RateLimiterProperties;
import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.RateLimitRule;
import jakarta.annotation.PostConstruct;
import jakarta.validation.Valid;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Reactive REST API for dynamic management of tenant rate limit policies at runtime.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>Constant-Time Authentication:</b> Validates {@code X-Admin-Key} in constant time using
 *       {@link MessageDigest#isEqual(byte[], byte[])} to eliminate timing attack vectors.</li>
 *   <li><b>Read-Your-Own-Writes Guarantee:</b> Updates both central Redis store and the node's local
 *       {@link PolicyCache} immediately on successful mutation.</li>
 *   <li><b>Strict Payload Validation:</b> Enforces algorithm invariants and tenant naming constraints,
 *       returning descriptive HTTP 400 errors for malformed requests.</li>
 * </ul>
 */
@RestController
@RequestMapping("/admin/tenants")
public class PolicyAdminController {

    private static final String HEADER_ADMIN_KEY = "X-Admin-Key";
    private static final Pattern TENANT_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9_-]{1,64}$");

    private final PolicyStore policyStore;
    private final PolicyCache policyCache;
    private final RateLimiterProperties properties;
    private final Environment environment;

    public PolicyAdminController(
            PolicyStore policyStore,
            PolicyCache policyCache,
            RateLimiterProperties properties,
            Environment environment
    ) {
        this.policyStore = Objects.requireNonNull(policyStore, "policyStore must not be null");
        this.policyCache = Objects.requireNonNull(policyCache, "policyCache must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.environment = Objects.requireNonNull(environment, "environment must not be null");
    }

    @PostConstruct
    public void validateAdminKeyConfiguration() {
        String key = properties.getAdmin().getApiKey();
        boolean isTestProfile = environment.acceptsProfiles(Profiles.of("test"));
        if (!isTestProfile && (key == null || key.isBlank())) {
            throw new IllegalStateException("FATAL: 'rl.admin.api-key' must not be blank in non-test profiles.");
        }
    }

    @PutMapping("/{tenantId}/rule")
    public Mono<ResponseEntity<RateLimitRuleDto>> updateTenantRule(
            @RequestHeader(value = HEADER_ADMIN_KEY, required = false) String adminKey,
            @PathVariable("tenantId") String tenantId,
            @Valid @RequestBody RateLimitRuleDto dto
    ) {
        authenticate(adminKey);
        validateTenantId(tenantId);
        validatePayload(dto);

        RateLimitRule rule = dto.toRule(tenantId);

        return policyStore.savePolicy(rule)
                .doOnSuccess(v -> policyCache.put(tenantId, rule))
                .thenReturn(ResponseEntity.ok(RateLimitRuleDto.fromRule(rule)));
    }

    @GetMapping("/{tenantId}/rule")
    public Mono<ResponseEntity<RateLimitRuleDto>> getTenantRule(
            @RequestHeader(value = HEADER_ADMIN_KEY, required = false) String adminKey,
            @PathVariable("tenantId") String tenantId
    ) {
        authenticate(adminKey);
        validateTenantId(tenantId);

        RateLimitRule rule = policyCache.resolve(tenantId);
        return Mono.just(ResponseEntity.ok(RateLimitRuleDto.fromRule(rule)));
    }

    @DeleteMapping("/{tenantId}/rule")
    public Mono<ResponseEntity<Void>> deleteTenantRule(
            @RequestHeader(value = HEADER_ADMIN_KEY, required = false) String adminKey,
            @PathVariable("tenantId") String tenantId
    ) {
        authenticate(adminKey);
        validateTenantId(tenantId);

        return policyStore.deletePolicy(tenantId)
                .doOnSuccess(v -> policyCache.remove(tenantId))
                .thenReturn(ResponseEntity.noContent().build());
    }

    @GetMapping
    public Mono<ResponseEntity<Map<String, RateLimitRuleDto>>> listAllTenants(
            @RequestHeader(value = HEADER_ADMIN_KEY, required = false) String adminKey
    ) {
        authenticate(adminKey);

        Map<String, RateLimitRuleDto> all = policyCache.getAll().entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> RateLimitRuleDto.fromRule(e.getValue())));

        return Mono.just(ResponseEntity.ok(all));
    }

    private void authenticate(String clientKey) {
        if (clientKey == null || clientKey.isBlank()) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Missing X-Admin-Key header");
        }

        String configuredKey = properties.getAdmin().getApiKey();
        if (configuredKey == null) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Admin authentication unconfigured");
        }

        byte[] a = clientKey.getBytes(StandardCharsets.UTF_8);
        byte[] b = configuredKey.getBytes(StandardCharsets.UTF_8);

        if (!MessageDigest.isEqual(a, b)) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid admin API key");
        }
    }

    private void validateTenantId(String tenantId) {
        if (tenantId == null || !TENANT_ID_PATTERN.matcher(tenantId).matches()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "tenantId must be alphanumeric, dash, or underscore and between 1 and 64 characters"
            );
        }
    }

    private void validatePayload(RateLimitRuleDto dto) {
        if (dto == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Request body is required");
        }

        AlgorithmType algorithm = (dto.algorithm() != null) ? dto.algorithm() : AlgorithmType.TOKEN_BUCKET;

        if (algorithm == AlgorithmType.TOKEN_BUCKET) {
            if (dto.capacity() != null && dto.capacity() <= 0) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Token bucket capacity must be > 0");
            }
            if (dto.refillPerSecond() != null && dto.refillPerSecond() <= 0) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Token bucket refillPerSecond must be > 0");
            }
        } else if (algorithm == AlgorithmType.SLIDING_WINDOW_COUNTER) {
            if (dto.windowSeconds() != null && dto.windowSeconds() <= 0) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Sliding window windowSeconds must be > 0");
            }
            if (dto.windowLimit() != null && dto.windowLimit() <= 0) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Sliding window windowLimit must be > 0");
            }
        }
    }
}
