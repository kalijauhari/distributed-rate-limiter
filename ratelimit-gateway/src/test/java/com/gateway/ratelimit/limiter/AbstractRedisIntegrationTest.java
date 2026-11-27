package com.gateway.ratelimit.limiter;

import org.junit.jupiter.api.BeforeAll;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.File;
import java.net.ServerSocket;
import java.util.List;

/**
 * Base integration test managing a shared Redis instance for the entire test suite.
 * Automatically utilizes Testcontainers (redis:7-alpine) when Docker is available,
 * and seamlessly falls back to a managed local Redis server process.
 */
@SpringBootTest
public abstract class AbstractRedisIntegrationTest {

    private static GenericContainer<?> redisContainer;
    private static Process localRedisProcess;
    protected static String redisHost = "127.0.0.1";
    protected static int redisPort = 0;
    private static boolean initialized = false;

    @BeforeAll
    static synchronized void startRedis() throws Exception {
        if (initialized) {
            return;
        }

        boolean dockerAvailable = false;
        try {
            dockerAvailable = DockerClientFactory.instance().isDockerAvailable();
        } catch (Throwable ignored) {
        }

        if (dockerAvailable) {
            redisContainer = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
                    .withExposedPorts(6379);
            redisContainer.start();
            redisHost = redisContainer.getHost();
            redisPort = redisContainer.getMappedPort(6379);
        } else {
            // Find a free ephemeral port
            try (ServerSocket socket = new ServerSocket(0)) {
                redisPort = socket.getLocalPort();
            }

            // Locate local redis-server executable
            String redisExe = findRedisExecutable();
            if (redisExe != null) {
                ProcessBuilder pb = new ProcessBuilder(
                        redisExe,
                        "--port", String.valueOf(redisPort),
                        "--save", "",
                        "--appendonly", "no"
                );
                localRedisProcess = pb.start();
                Thread.sleep(800);
            }
        }

        // Register shutdown hook once for JVM lifecycle
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (redisContainer != null && redisContainer.isRunning()) {
                redisContainer.stop();
            }
            if (localRedisProcess != null && localRedisProcess.isAlive()) {
                localRedisProcess.destroyForcibly();
            }
        }));

        initialized = true;
    }

    private static String findRedisExecutable() {
        List<String> candidatePaths = List.of(
                "redis-server",
                "redis-server.exe",
                System.getProperty("user.home") + "\\AppData\\Local\\Microsoft\\WinGet\\Packages\\taizod1024.redis-windows-fork_Microsoft.Winget.Source_8wekyb3d8bbwe\\redis-server.exe",
                "C:\\Program Files\\Redis\\redis-server.exe",
                "/usr/local/bin/redis-server",
                "/usr/bin/redis-server"
        );

        for (String path : candidatePaths) {
            try {
                if (path.contains("\\") || path.contains("/")) {
                    File file = new File(path);
                    if (file.exists() && file.canExecute()) {
                        return file.getAbsolutePath();
                    }
                } else {
                    Process p = new ProcessBuilder(path, "--version").start();
                    if (p.waitFor() == 0) {
                        return path;
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return null;
    }

    @DynamicPropertySource
    static void configureRedisProperties(DynamicPropertyRegistry registry) {
        try {
            startRedis();
        } catch (Exception e) {
            throw new RuntimeException("Failed to initialize Redis for test suite", e);
        }
        registry.add("spring.data.redis.host", () -> redisHost);
        registry.add("spring.data.redis.port", () -> redisPort);
        registry.add("spring.data.redis.timeout", () -> "2000ms");
    }
}
