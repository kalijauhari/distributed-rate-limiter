package com.gateway.upstream;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Lightweight upstream service to act as the backend target for the API Gateway.
 */
@SpringBootApplication
public class DemoUpstreamApplication {

    public static void main(String[] args) {
        SpringApplication.run(DemoUpstreamApplication.class, args);
    }
}
