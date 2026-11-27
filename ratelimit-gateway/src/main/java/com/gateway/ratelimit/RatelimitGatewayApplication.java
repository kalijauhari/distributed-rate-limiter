package com.gateway.ratelimit;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Main entrypoint for the Distributed Rate Limiting API Gateway.
 * Configured as a fully non-blocking Spring Cloud Gateway application.
 */
@SpringBootApplication
public class RatelimitGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(RatelimitGatewayApplication.class, args);
    }
}
