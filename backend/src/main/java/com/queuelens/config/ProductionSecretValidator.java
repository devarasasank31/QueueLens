package com.queuelens.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * Fails fast at startup in production when a placeholder secret was left
 * untouched. Development defaults are acceptable only outside the prod profile.
 */
@Component
public class ProductionSecretValidator implements InitializingBean {

    private static final Logger log = LoggerFactory.getLogger(ProductionSecretValidator.class);

    private static final String PROD_SECRET_PLACEHOLDER = "dev-only-queuelens-jwt-secret";

    private final Environment environment;

    public ProductionSecretValidator(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void afterPropertiesSet() {
        if (!environment.matchesProfiles("prod")) {
            return;
        }
        String origin = environment.getProperty("queuelens.jwt.secret.origin", "environment");
        String secret = environment.getProperty("queuelens.jwt.secret", "");
        if (secret.isBlank() || secret.contains(PROD_SECRET_PLACEHOLDER)) {
            throw new IllegalStateException(
                    "prod profile requires a real JWT_SECRET environment variable; refusing to start");
        }
        log.info("Production secret validation passed (secret source: {})", origin);
    }
}
