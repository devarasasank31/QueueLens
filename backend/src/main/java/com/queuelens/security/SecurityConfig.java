package com.queuelens.security;

import java.util.List;

import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;

import com.queuelens.config.QueueLensProperties;

import java.util.List;

import org.springframework.context.annotation.Bean;

/**
 * Stateless security baseline.
 *
 * <p>Development baseline: the API surface is open while the JWT authentication
 * layer lands in the immediately following commit. Health, actuator, and
 * OpenAPI endpoints are always public — they contain no business data and are
 * needed for container orchestration.</p>
 *
 * <p>Production hardening (RBAC, rate limiting, audit of auth events) is covered
 * in the integration/quality phase.</p>
 */
@Configuration
@EnableWebSecurity
@EnableMethodSecurity
public class SecurityConfig {

    /** Paths that never require authentication. */
    static final String[] PUBLIC_PATHS = {
            "/api/health",
            "/actuator/**",
            "/actuator/health/**",
            "/v3/api-docs/**",
            "/swagger-ui/**",
            "/swagger-ui.html",
            "/error"
    };

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        http
                // Stateless REST + WebSocket: CSRF is not applicable (no cookies).
                .csrf(AbstractHttpConfigurer::disable)
                .cors(cors -> cors.configurationSource(null))
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(PUBLIC_PATHS).permitAll()
                        // API becomes bearer-authenticated once JWT lands.
                        .requestMatchers("/api/**").permitAll()
                        .anyRequest().permitAll())
                .httpBasic(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .logout(AbstractHttpConfigurer::disable);
        return http.build();
    }
}
