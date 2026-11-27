package com.gateway.ratelimit.config;

import com.gateway.ratelimit.core.model.AlgorithmType;
import com.gateway.ratelimit.core.model.FallbackStrategy;
import com.gateway.ratelimit.core.model.RateLimitRule;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Configuration properties for the distributed rate limiting engine and dynamic policy plane.
 */
@Component
@ConfigurationProperties(prefix = "rl")
public class RateLimiterProperties {

    private boolean trustForwardedFor = false;
    private Duration redisTimeout = Duration.ofMillis(20);
    private Admin admin = new Admin();
    private Config config = new Config();
    private CircuitBreakerProperties circuitBreaker = new CircuitBreakerProperties();
    private Fallback fallback = new Fallback();
    private DefaultPolicy defaultPolicy = new DefaultPolicy();
    private int tenantCapacityMultiplier = 10;

    public Fallback getFallback() {
        return fallback;
    }

    public void setFallback(Fallback fallback) {
        this.fallback = fallback;
    }

    public boolean isTrustForwardedFor() {
        return trustForwardedFor;
    }

    public Duration getRedisTimeout() {
        return redisTimeout;
    }

    public void setRedisTimeout(Duration redisTimeout) {
        this.redisTimeout = redisTimeout;
    }

    public CircuitBreakerProperties getCircuitBreaker() {
        return circuitBreaker;
    }

    public void setCircuitBreaker(CircuitBreakerProperties circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
    }

    public void setTrustForwardedFor(boolean trustForwardedFor) {
        this.trustForwardedFor = trustForwardedFor;
    }

    public Admin getAdmin() {
        return admin;
    }

    public void setAdmin(Admin admin) {
        this.admin = admin;
    }

    public Config getConfig() {
        return config;
    }

    public void setConfig(Config config) {
        this.config = config;
    }

    public DefaultPolicy getDefaultPolicy() {
        return defaultPolicy;
    }

    public void setDefaultPolicy(DefaultPolicy defaultPolicy) {
        this.defaultPolicy = defaultPolicy;
    }

        public int getTenantCapacityMultiplier() {
        return Math.max(1, tenantCapacityMultiplier);
    }

    public void setTenantCapacityMultiplier(int tenantCapacityMultiplier) {
        this.tenantCapacityMultiplier = Math.max(1, tenantCapacityMultiplier);
    }

    public RateLimitRule buildDefaultRule() {
        if (defaultPolicy.getAlgorithm() == AlgorithmType.TOKEN_BUCKET) {
            return RateLimitRule.tokenBucket(
                    "__default__",
                    defaultPolicy.getCapacity(),
                    defaultPolicy.getRefillPerSecond(),
                    defaultPolicy.getFallbackStrategy()
            );
        } else {
            return RateLimitRule.slidingWindow(
                    "__default__",
                    defaultPolicy.getWindowLimit(),
                    defaultPolicy.getWindow(),
                    defaultPolicy.getFallbackStrategy()
            );
        }
    }

    public static class Admin {
        private String apiKey = "dev-admin-key-change-in-production";

        public String getApiKey() {
            return apiKey;
        }

        public void setApiKey(String apiKey) {
            this.apiKey = apiKey;
        }
    }

    public static class Config {
        private int resyncIntervalSeconds = 30;

        public int getResyncIntervalSeconds() {
            return resyncIntervalSeconds;
        }

        public void setResyncIntervalSeconds(int resyncIntervalSeconds) {
            this.resyncIntervalSeconds = resyncIntervalSeconds;
        }
    }

    public static class CircuitBreakerProperties {
        private float failureRateThreshold = 50.0f;
        private int minimumNumberOfCalls = 10;
        private int slidingWindowSize = 20;
        private Duration waitDurationInOpenState = Duration.ofSeconds(5);
        private double openStateJitterFactor = 0.2;
        private int permittedNumberOfCallsInHalfOpenState = 3;
        private float slowCallRateThreshold = 50.0f;
        private Duration slowCallDurationThreshold = Duration.ofMillis(20);
        private boolean automaticTransitionFromOpenToHalfOpenEnabled = true;

        public boolean isAutomaticTransitionFromOpenToHalfOpenEnabled() {
            return automaticTransitionFromOpenToHalfOpenEnabled;
        }

        public void setAutomaticTransitionFromOpenToHalfOpenEnabled(boolean automaticTransitionFromOpenToHalfOpenEnabled) {
            this.automaticTransitionFromOpenToHalfOpenEnabled = automaticTransitionFromOpenToHalfOpenEnabled;
        }

        public float getFailureRateThreshold() {
            return failureRateThreshold;
        }

        public void setFailureRateThreshold(float failureRateThreshold) {
            this.failureRateThreshold = failureRateThreshold;
        }

        public int getMinimumNumberOfCalls() {
            return minimumNumberOfCalls;
        }

        public void setMinimumNumberOfCalls(int minimumNumberOfCalls) {
            this.minimumNumberOfCalls = minimumNumberOfCalls;
        }

        public int getSlidingWindowSize() {
            return slidingWindowSize;
        }

        public void setSlidingWindowSize(int slidingWindowSize) {
            this.slidingWindowSize = slidingWindowSize;
        }

        public double getOpenStateJitterFactor() {
            return openStateJitterFactor;
        }

        public void setOpenStateJitterFactor(double openStateJitterFactor) {
            this.openStateJitterFactor = openStateJitterFactor;
        }

        public Duration getWaitDurationInOpenState() {
            return waitDurationInOpenState;
        }

        public void setWaitDurationInOpenState(Duration waitDurationInOpenState) {
            this.waitDurationInOpenState = waitDurationInOpenState;
        }

        public int getPermittedNumberOfCallsInHalfOpenState() {
            return permittedNumberOfCallsInHalfOpenState;
        }

        public void setPermittedNumberOfCallsInHalfOpenState(int permittedNumberOfCallsInHalfOpenState) {
            this.permittedNumberOfCallsInHalfOpenState = permittedNumberOfCallsInHalfOpenState;
        }

        public float getSlowCallRateThreshold() {
            return slowCallRateThreshold;
        }

        public void setSlowCallRateThreshold(float slowCallRateThreshold) {
            this.slowCallRateThreshold = slowCallRateThreshold;
        }

        public Duration getSlowCallDurationThreshold() {
            return slowCallDurationThreshold;
        }

        public void setSlowCallDurationThreshold(Duration slowCallDurationThreshold) {
            this.slowCallDurationThreshold = slowCallDurationThreshold;
        }
    }

    public static class Fallback {
        private int instanceCount = 1;

        public int getInstanceCount() {
            return Math.max(1, instanceCount);
        }

        public void setInstanceCount(int instanceCount) {
            this.instanceCount = Math.max(1, instanceCount);
        }
    }

    public static class DefaultPolicy {
        private AlgorithmType algorithm = AlgorithmType.TOKEN_BUCKET;
        private long capacity = 100;
        private double refillPerSecond = 20.0;
        private Duration window = Duration.ofSeconds(60);
        private long windowLimit = 1000;
        private FallbackStrategy fallbackStrategy = FallbackStrategy.LOCAL_FALLBACK;

        public AlgorithmType getAlgorithm() {
            return algorithm;
        }

        public void setAlgorithm(AlgorithmType algorithm) {
            this.algorithm = algorithm;
        }

        public long getCapacity() {
            return capacity;
        }

        public void setCapacity(long capacity) {
            this.capacity = capacity;
        }

        public double getRefillPerSecond() {
            return refillPerSecond;
        }

        public void setRefillPerSecond(double refillPerSecond) {
            this.refillPerSecond = refillPerSecond;
        }

        public Duration getWindow() {
            return window;
        }

        public void setWindow(Duration window) {
            this.window = window;
        }

        public long getWindowLimit() {
            return windowLimit;
        }

        public void setWindowLimit(long windowLimit) {
            this.windowLimit = windowLimit;
        }

        public FallbackStrategy getFallbackStrategy() {
            return fallbackStrategy;
        }

        public void setFallbackStrategy(FallbackStrategy fallbackStrategy) {
            this.fallbackStrategy = fallbackStrategy;
        }
    }
}
