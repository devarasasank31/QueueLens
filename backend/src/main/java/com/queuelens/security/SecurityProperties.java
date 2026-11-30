package com.queuelens.security;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Security configuration bound under {@code queuelens.security.*}.
 * The bootstrap admin password is environment-driven and never committed.
 */
@ConfigurationProperties(prefix = "queuelens.security")
public record SecurityProperties(
        Bootstrap bootstrap
) {
    public record Bootstrap(String username, String password) {
    }
}
