package com.gateway.ratelimit.limiter.redis;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;

/**
 * Registry pre-compiling and caching Lua scripts as {@link RedisScript} beans.
 *
 * <p>Design Decision: Pre-loading scripts allows Spring Data Redis to execute scripts
 * using {@code EVALSHA} (passing the 40-character SHA-1 digest) rather than transmitting
 * full Lua script text across the network on every request. Lettuce handles {@code NOSCRIPT}
 * errors transparently by falling back to {@code EVAL}.
 */
@Configuration
public class RedisScriptRegistry {

    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    public RedisScript<List> tokenBucketScript() {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("scripts/token_bucket.lua"));
        script.setResultType(List.class);
        return script;
    }

    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    public RedisScript<List> slidingWindowScript() {
        DefaultRedisScript<List> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("scripts/sliding_window.lua"));
        script.setResultType(List.class);
        return script;
    }
}
