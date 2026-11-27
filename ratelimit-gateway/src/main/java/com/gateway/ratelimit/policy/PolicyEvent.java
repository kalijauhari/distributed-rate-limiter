package com.gateway.ratelimit.policy;

/**
 * Event published to Redis Pub/Sub channel when a tenant rate limit rule is modified.
 */
public record PolicyEvent(
        String op,
        String tenantId
) {
    public static final String OP_UPSERT = "UPSERT";
    public static final String OP_DELETE = "DELETE";

    public static PolicyEvent upsert(String tenantId) {
        return new PolicyEvent(OP_UPSERT, tenantId);
    }

    public static PolicyEvent delete(String tenantId) {
        return new PolicyEvent(OP_DELETE, tenantId);
    }
}
