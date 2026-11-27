package com.gateway.ratelimit.config;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.SocketOptions;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;

import java.time.Duration;

/**
 * Reactive Redis configuration optimized for ultra-low latency gateway filters.
 *
 * <p>Design Decisions:
 * <ul>
 *   <li><b>Non-blocking Lettuce:</b> Uses Lettuce's reactive non-blocking event loop on Netty.</li>
 *   <li><b>ClientOptions Resilience:</b> Configures {@code disconnectedBehavior(REJECT_COMMANDS)} and {@code autoReconnect(true)}
 *       to immediately fail fast without buffering commands indefinitely when Redis is disconnected.</li>
 *   <li><b>Strict Timeout:</b> Command timeout set slightly above the rate limiter timeout (e.g. 50ms-100ms) to ensure
 *       the client socket releases resources deterministically.</li>
 *   <li><b>KeepAlive &amp; TCP NoDelay:</b> Enables TCP NoDelay and keepalive to minimize packet overhead.</li>
 * </ul>
 */
@Configuration
public class ReactiveRedisConfig {

    @Bean
    @Primary
    public ReactiveRedisConnectionFactory reactiveRedisConnectionFactory(
            @Value("${spring.data.redis.host:localhost}") String host,
            @Value("${spring.data.redis.port:6379}") int port,
            @Value("${spring.data.redis.timeout:100ms}") Duration commandTimeout,
            RateLimiterProperties properties
    ) {
        RedisStandaloneConfiguration serverConfig = new RedisStandaloneConfiguration(host, port);

        // Command timeout slightly above the limiter timeout (e.g. max of spring.data.redis.timeout and limiter timeout + 30ms)
        Duration effectiveCommandTimeout = commandTimeout;
        if (properties != null && properties.getRedisTimeout() != null) {
            Duration limiterPlusBuffer = properties.getRedisTimeout().plusMillis(30);
            if (effectiveCommandTimeout.compareTo(limiterPlusBuffer) < 0) {
                effectiveCommandTimeout = limiterPlusBuffer;
            }
        }

        ClientOptions clientOptions = ClientOptions.builder()
                .socketOptions(SocketOptions.builder()
                        .connectTimeout(effectiveCommandTimeout)
                        .keepAlive(true)
                        .tcpNoDelay(true)
                        .build())
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .autoReconnect(true)
                .build();

        LettuceClientConfiguration clientConfig = LettuceClientConfiguration.builder()
                .clientOptions(clientOptions)
                .commandTimeout(effectiveCommandTimeout)
                .build();

        LettuceConnectionFactory factory = new LettuceConnectionFactory(serverConfig, clientConfig);
        factory.afterPropertiesSet();
        return factory;
    }

    @Bean
    public ReactiveStringRedisTemplate reactiveStringRedisTemplate(ReactiveRedisConnectionFactory connectionFactory) {
        return new ReactiveStringRedisTemplate(connectionFactory);
    }

    @Bean
    public com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter localInMemoryRateLimiter() {
        return new com.gateway.ratelimit.core.limiter.LocalInMemoryRateLimiter();
    }
}
