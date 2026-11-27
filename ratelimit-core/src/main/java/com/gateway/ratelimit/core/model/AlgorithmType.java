package com.gateway.ratelimit.core.model;

/**
 * Enumeration of supported distributed rate limiting algorithms.
 */
public enum AlgorithmType {
    /**
     * Classic Token Bucket algorithm: Allows bursts up to bucket capacity and refills
     * at a constant rate per second.
     */
    TOKEN_BUCKET,

    /**
     * Sliding Window Counter algorithm: Approximates sliding window counts in O(1) memory
     * using two consecutive fixed-window counters and time-weighted estimation.
     */
    SLIDING_WINDOW_COUNTER
}
