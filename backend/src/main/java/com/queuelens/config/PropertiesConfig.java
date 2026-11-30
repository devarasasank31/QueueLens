package com.queuelens.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import com.queuelens.security.SecurityProperties;

@Configuration
@EnableConfigurationProperties({QueueLensProperties.class, SecurityProperties.class})
public class PropertiesConfig {
}
