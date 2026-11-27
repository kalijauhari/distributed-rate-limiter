# Failure Modes & Resilience Architecture

This document describes the failure modes, fallback strategies, risk profiles, and operational caveats of the distributed rate limiter.

---

## 1. Fallback Strategies

| Strategy | When to Use | Risk | Blast Radius | CAP Trade-Off |
| :--- | :--- | :--- | :--- | :--- |
| **`FAIL_OPEN`** | Non-critical read APIs, public telemetry, search, or user-facing endpoints where user experience and availability take precedence over strict quota enforcement. | Upstream backend services can be overwhelmed by sudden traffic surges during a Redis outage; potential cascading system exhaustion. | **Global / Downstream**: Upstream microservices receive unmetered traffic up to gateway capacity limits. | **AP (Availability over Consistency)**: Guarantees 100% request throughput at the expense of quota consistency. |
| **`FAIL_CLOSED`** | High-cost compute endpoints, LLM inference APIs, billing / payment gateways, and external third-party metered services. | Legitimate callers receive HTTP 503 Service Unavailable errors even when upstream services are healthy. | **Tenant / Client**: Isolated strictly to the clients calling the protected endpoint; protects upstream infrastructure from collapse. | **CP (Consistency over Availability)**: Upholds quota invariants and backend safety over client availability. |
| **`LOCAL_FALLBACK`** | Standard business APIs requiring best-effort rate limiting without global coordination when the distributed store is down. | Quota enforcement is partitioned across $N$ gateway instances; uneven load balancing among gateway nodes can result in early or late throttling. | **Bounded / Localized**: Each gateway node independently throttles traffic based on its local slice of the quota ($\text{Capacity} / N$). | **Partition-Tolerant Approximation**: Sacrifices global consistency to maintain local availability and aggregate protection. |

---

## 2. Key Architecture & Operational Caveats

### 2.1 The Known Limitation: Local Fallback Bucket Starts Full
When Redis encounters an outage or the circuit breaker trips to `OPEN`, the gateway nodes switch to the `LOCAL_FALLBACK` strategy using `LocalInMemoryRateLimiter`.

* **The Limitation**: Because local in-memory token state is not kept continuously synchronized with Redis during normal operation (to avoid cross-node communication overhead), each gateway node initializes a fresh token bucket upon the first local fallback request.
* **Impact**: Each node's local bucket starts **completely full** with $\lfloor \text{Capacity} / N \rfloor$ tokens.
* **Transient Surge**: If a tenant had already exhausted their global quota in Redis immediately before the outage, the switch to local fallback will grant a transient "burst" of up to $N \times (\text{Capacity} / N) \approx \text{Global Capacity}$ before local throttling takes effect.

---

### 2.2 The Double-Count After Timeout Caveat
The gateway enforces a strict SLA timeout (production default: `20 ms`) on the reactive Redis call via Reactor's `.timeout()` operator.

* **The Caveat**: When the `20 ms` timeout fires, the gateway cancels the reactive subscription and immediately invokes the fallback handler. However, cancelling the subscriber does **not** abort a Redis command that is already in-flight or queued in the Redis single-threaded execution queue.
* **Mechanism**: Redis will still process the Lua script to completion, deducting tokens or adding timestamps to the sorted set.
* **Outcome**: If the caller retries the request following a timeout or failure response, the subsequent retry will deduct *another* token in Redis. This causes **token double-counting** for that request attempt.

---

## 3. Resilience Mechanisms & Design Decisions

### 3.1 Why a Timeout Alone is Not Enough
A timeout operator merely caps the duration the gateway waits for a single request. Under sustained Redis degradation:
- Every incoming request would still attempt a Redis network call and wait the full `20 ms` before timing out.
- Under 10,000 req/s, this would hold 200 concurrent reactive pipelines per node in pending timeout states, causing latency degradation, Netty socket buffer bloat, and CPU waste.
- A **Circuit Breaker** is required to detect repeated failures or timeouts, fast-fail immediately (`< 0.1 ms`), and protect both Redis and the gateway from cascading failure.

### 3.2 Thundering Herd on Recovery and How `HALF_OPEN` Limits It
When a failed Redis instance comes back online:
- If all gateway nodes immediately sent 100% of their 10,000+ req/s traffic back to Redis simultaneously, the cold Redis instance and connection pool would instantly be overwhelmed (thundering herd problem).
- The `HALF_OPEN` state limits the number of trial probe requests (production default: `permittedNumberOfCallsInHalfOpenState = 3`).
- Only a tiny fraction of requests are permitted to probe Redis. If and only if these probes succeed does the circuit transition to `CLOSED`, smoothly resuming full traffic without overloading the recovered backend.

### 3.3 Why the Circuit Breaker is Shared Across Tenants
- Redis connection failures, timeouts, and network partitions are **infrastructure-level** faults affecting the entire Redis instance/cluster, not specific to an individual tenant's business logic.
- Maintaining separate circuit breakers per tenant would require thousands of breaker state machines, diluting the failure sample size for low-traffic tenants and failing to trip the breaker when the shared database is down.
- A shared circuit breaker provides fast, statistically robust failure detection across the entire connection pool while allowing individual tenants to configure their own `FallbackStrategy` (`FAIL_OPEN`, `FAIL_CLOSED`, `LOCAL_FALLBACK`) when the breaker opens.
