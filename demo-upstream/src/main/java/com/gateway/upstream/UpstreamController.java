package com.gateway.upstream;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;

/**
 * Controller serving standard upstream verification endpoints:
 * - GET /api/hello: immediate response for latency benchmarking
 * - GET /api/slow: delayed response (50ms) to test concurrent gateway pipeline behavior
 */
@RestController
@RequestMapping("/api")
public class UpstreamController {

    @GetMapping("/hello")
    public Mono<ResponseEntity<Map<String, String>>> hello() {
        return Mono.just(ResponseEntity.ok(Map.of("message", "hello from upstream", "status", "UP")));
    }

    @GetMapping("/slow")
    public Mono<ResponseEntity<Map<String, String>>> slow() {
        return Mono.delay(Duration.ofMillis(50))
                .thenReturn(ResponseEntity.ok(Map.of("message", "slow response", "status", "UP")));
    }
}
