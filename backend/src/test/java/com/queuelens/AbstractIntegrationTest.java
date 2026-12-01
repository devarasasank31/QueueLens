package com.queuelens;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.queuelens.consumer.ConsumerRuntime;

/**
 * Base class for integration tests. Runs a real PostgreSQL and RabbitMQ via
 * Testcontainers so migrations, Hibernate validation, and AMQP topology are
 * exercised against the same engines used in production-like environments.
 *
 * <p>Containers are started exactly once per JVM in a static initializer
 * instead of via {@code @Container}: the JUnit extension stops static
 * containers after <i>every</i> test class and restarts them on a new random
 * port, while Spring caches application contexts (and their JDBC URLs) across
 * classes — leaving later classes pointed at a dead port. A JVM-exit Ryuk
 * reaper still cleans the containers up.</p>
 */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers(disabledWithoutDocker = true)
public abstract class AbstractIntegrationTest {

    @SuppressWarnings("resource")
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine")
            .withDatabaseName("queuelens")
            .withUsername("queuelens")
            .withPassword("queuelens")
            .withStartupTimeout(Duration.ofSeconds(60));

    @SuppressWarnings("resource")
    static final RabbitMQContainer RABBITMQ = new RabbitMQContainer("rabbitmq:4.4-management-alpine")
            .withStartupTimeout(Duration.ofSeconds(90));

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            POSTGRES.start();
            RABBITMQ.start();
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.rabbitmq.host", RABBITMQ::getHost);
        registry.add("spring.rabbitmq.port", RABBITMQ::getAmqpPort);
        registry.add("spring.rabbitmq.username", RABBITMQ::getAdminUsername);
        registry.add("spring.rabbitmq.password", RABBITMQ::getAdminPassword);
        // Keep test runs quiet and deterministic.
        registry.add("logging.level.com.queuelens", () -> "INFO");
    }

    @Autowired
    private ConsumerRuntime consumerRuntime;

    @BeforeEach
    void cleanSharedState() {
        // Subclasses may override; default does nothing.
    }

    @AfterEach
    void stopLeakedConsumers() {
        // The consumer API under test starts real listener containers; never
        // let one outlive its test and consume the next test's messages.
        consumerRuntime.stopAll();
    }
}
