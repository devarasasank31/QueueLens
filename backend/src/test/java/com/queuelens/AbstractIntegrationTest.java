package com.queuelens;

import java.time.Duration;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Base class for integration tests. Runs a real PostgreSQL and RabbitMQ via
 * Testcontainers so migrations, Hibernate validation, and AMQP topology are
 * exercised against the same engines used in production-like environments.
 *
 * <p>Containers are shared across the JVM (static) to keep suite runtime sane.</p>
 */
@SpringBootTest
@ActiveProfiles("test")
@Testcontainers(disabledWithoutDocker = true)
public abstract class AbstractIntegrationTest {

    @Container
    @SuppressWarnings("resource")
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine")
            .withDatabaseName("queuelens")
            .withUsername("queuelens")
            .withPassword("queuelens")
            .withStartupTimeout(Duration.ofSeconds(60));

    @Container
    @SuppressWarnings("resource")
    static final RabbitMQContainer RABBITMQ = new RabbitMQContainer("rabbitmq:4.4-management-alpine")
            .withStartupTimeout(Duration.ofSeconds(90));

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

    @BeforeEach
    void cleanSharedState() {
        // Subclasses may override; default does nothing.
    }
}
