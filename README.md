# Distributed Rate Limiter & API Gateway (`ratelimit-gateway`)

A distributed rate limiter built as a Spring Cloud Gateway filter (Java 21, Spring Boot 3.3, reactive Lettuce, Redis Lua scripts, Caffeine, Resilience4j).

## Features
- Non-blocking pipeline (Reactor + Lettuce).
- Token Bucket and Sliding Window Counter, each as one atomic Redis Lua script.
- Dual-layer limits: per-tenant and per-API-key/user.
- Dynamic per-tenant policies: local Caffeine cache, Redis storage, Pub/Sub invalidation, admin REST API.
- Redis failure handling: timeout + circuit breaker (randomized open-state wait) + per-tenant `FAIL_OPEN` / `FAIL_CLOSED` / `LOCAL_FALLBACK`.
- Micrometer metrics on a separate management port, Prometheus + Grafana provisioning.

## Architecture

```mermaid
flowchart LR
    C[Client] --> G

    subgraph G[Spring Cloud Gateway]
        F[DistributedRateLimit filter] --> PC[PolicyCache<br/>Caffeine]
        F --> D[RateLimiterDispatcher]
        D --> R[ResilientRateLimiter<br/>timeout + circuit breaker]
        R -->|Redis error / open circuit| FB{FallbackStrategy}
        FB --> FO[FAIL_OPEN: allow]
        FB --> FC[FAIL_CLOSED: 503]
        FB --> LF[LOCAL_FALLBACK:<br/>in-memory bucket]
    end

    R --> RD[(Redis<br/>Lua scripts)]
    PS[Policy Pub/Sub] -.invalidate.-> PC
    RD --- PS
    G -->|allowed| U[Upstream service]
    G -->|management port 9091| M[/actuator/prometheus/]
    M --> P[Prometheus] --> GR[Grafana]
```

## Modules
- `ratelimit-core`: domain models, `RateLimiter` interface, `LocalInMemoryRateLimiter`.
- `ratelimit-gateway`: gateway app, Redis limiters, resilience, policies, metrics.
- `demo-upstream`: `/api/hello`, `/api/slow` test upstream.
- `observability`: Prometheus config and Grafana dashboard.
- `loadtest`: k6 scripts.
- `docs`: failure modes.

## How to run

```bash
docker compose up -d                      # Redis, Prometheus, Grafana
mvn clean verify                          # needs Docker for the Testcontainers/Toxiproxy tests
mvn -pl demo-upstream spring-boot:run     # upstream on :8081
mvn -pl ratelimit-gateway spring-boot:run # gateway on :8080, management on :9091
```

- Metrics: <http://localhost:9091/actuator/prometheus> (override port with `MANAGEMENT_PORT`).
- Grafana: <http://localhost:3000> (admin/admin), dashboard "Distributed Rate Limiter Dashboard".
- Set a tenant policy:
  ```bash
  curl -X PUT localhost:8080/admin/tenants/acme/rule -H 'X-Admin-Key: admin-secret-token' \
       -H 'Content-Type: application/json' \
       -d '{"algorithm":"TOKEN_BUCKET","capacity":50,"refillPerSecond":10,"fallbackStrategy":"FAIL_CLOSED"}'
  ```

### Metrics
| Metric | Type | Tags |
|---|---|---|
| `ratelimit_decisions_total` | counter | `tenant`, `decision` (allowed/denied/degraded/unavailable) |
| `ratelimit_check_duration_seconds` | timer, percentile histogram | `algorithm` |
| `ratelimit_fallback_total` | counter | `strategy`, `error` |
| `ratelimit_circuit_state` | gauge (0 closed, 1 open, 2 half-open) | `name` |

The `tenant` tag is the tenant id only if it has an explicit policy (max 100 distinct values), otherwise `other`.

### Load tests (k6)
```bash
k6 run loadtest/smoke.js
k6 run loadtest/steady.js     # ramps to 10k req/s
k6 run loadtest/hot_key.js    # single tenant + key
```

## Benchmarks

Placeholder: not yet measured.

| Scenario | Target req/s | Achieved req/s | p50 (ms) | p99 (ms) | Error rate | Hardware / setup |
|---|---|---|---|---|---|---|
| smoke | 2 | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |
| steady (ramp) | 10,000 | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |
| hot key | 2,000 | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |

## Tradeoffs and what I'd change
- **Single Redis, no clustering test.** Keys use hash tags (`rl:{tenant}:...`) so Cluster should work, but it is untested. The tenant-layer key is a hot key by design; it caps one tenant at one shard's throughput.
- **Fail-open vs. fail-closed is per tenant.** Safe default is `LOCAL_FALLBACK`, which divides limits by an assumed `instanceCount`. That count is static config; I'd source it from service discovery.
- **One circuit breaker for all algorithms and tenants.** A single misbehaving script trips it for everyone. Per-algorithm breakers would be a small change.
- **Breaker only records timeouts and Redis connectivity errors.** Lua/script errors do not trip it, so a bad script returns errors instead of silently degrading. The cost is that those errors surface to callers.
- **Policy propagation is eventually consistent.** Pub/Sub can drop messages; a periodic resync bounds staleness (default 30s). Streams or versioned policies would remove the gap.
- **Redis time in Lua** avoids clock skew between gateways but adds a `TIME` call per request.
- **Metrics cardinality is capped, not eliminated.** The 100-tenant tag budget is first-come; tenants admitted later are lumped into `other`. For large fleets, per-tenant data belongs in logs or a separate store.
- **Admin API uses a single shared key.** I'd replace it with mTLS or OIDC and keep it off the public listener.
- **Benchmarks are not yet run**; the numbers above are placeholders until measured on dedicated hardware.
