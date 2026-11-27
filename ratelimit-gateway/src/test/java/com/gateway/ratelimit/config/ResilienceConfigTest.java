package com.gateway.ratelimit.config;

import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisConnectionException;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisSystemException;

import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;

class ResilienceConfigTest {

    @Test
    void classifiesFailures() {
        assertThat(ResilienceConfig.isRedisFailure(new TimeoutException())).isTrue();
        assertThat(ResilienceConfig.isRedisFailure(new RedisConnectionException("down"))).isTrue();
        assertThat(ResilienceConfig.isRedisFailure(
                new RedisSystemException("wrapped", new RedisConnectionException("down")))).isTrue();
        assertThat(ResilienceConfig.isRedisFailure(
                new RedisCommandExecutionException("LOADING Redis is loading"))).isTrue();
        assertThat(ResilienceConfig.isRedisFailure(
                new RedisCommandExecutionException("WRONGTYPE bad key type"))).isFalse();
        assertThat(ResilienceConfig.isRedisFailure(new IllegalStateException("bug"))).isFalse();
    }
}