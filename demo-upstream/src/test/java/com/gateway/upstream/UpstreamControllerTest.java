package com.gateway.upstream;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.test.web.reactive.server.WebTestClient;

@WebFluxTest(UpstreamController.class)
class UpstreamControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void shouldReturnHello() {
        webTestClient.get()
                .uri("/api/hello")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.message").isEqualTo("hello from upstream")
                .jsonPath("$.status").isEqualTo("UP");
    }

    @Test
    void shouldReturnSlow() {
        webTestClient.get()
                .uri("/api/slow")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.message").isEqualTo("slow response");
    }
}
