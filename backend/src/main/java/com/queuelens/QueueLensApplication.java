package com.queuelens;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class QueueLensApplication {

    public static void main(String[] args) {
        SpringApplication.run(QueueLensApplication.class, args);
    }
}
