package com.queuelens.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;

/**
 * OpenAPI/Swagger configuration: metadata, JWT bearer scheme, and servers.
 * Docs are served at {@code /swagger-ui.html}.
 */
@Configuration
public class OpenApiConfig {

    public static final String SECURITY_SCHEME = "bearerAuth";

    @Bean
    public OpenAPI queuelensOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("QueueLens API")
                        .description("""
                                REST API for QueueLens — a distributed message queue simulator
                                and observability platform.

                                All timestamps are UTC. Identifiers are UUIDs. Error responses
                                use a consistent envelope with a stable `code` field.
                                """)
                        .version("v1")
                        .contact(new Contact().name("QueueLens").url("https://github.com/devarasasank31/QueueLens")))
                .addServersItem(new Server().url("/").description("Current host"))
                .addSecurityItem(new SecurityRequirement().addList(SECURITY_SCHEME))
                .components(new Components()
                        .addSecuritySchemes(SECURITY_SCHEME, new SecurityScheme()
                                .type(SecurityScheme.Type.HTTP)
                                .scheme("bearer")
                                .bearerFormat("JWT")
                                .description("Paste the JWT obtained from POST /api/auth/login")));
    }
}
