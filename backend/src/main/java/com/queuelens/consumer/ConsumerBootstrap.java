package com.queuelens.consumer;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import com.queuelens.queue.QueueStatus;

/**
 * Starts consumers for every ACTIVE queue when the application boots, so a
 * restarted QueueLens resumes consuming without operator action.
 *
 * <p>Ordered right after {@link com.queuelens.broker.BrokerStartupSync} so
 * the work queues exist before listeners attach. Startup is best-effort: a
 * queue whose consumer cannot start is logged and skipped — mirroring the
 * topology sync — and the operator can start it again from the API. When
 * {@code queuelens.consumers.auto-startup} is disabled the runner does
 * nothing (consumers then start only through the API).</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class ConsumerBootstrap implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(ConsumerBootstrap.class);

    private final ConsumerService consumerService;
    private final QueueConfigurationRepository queueRepository;

    public ConsumerBootstrap(ConsumerService consumerService,
                             QueueConfigurationRepository queueRepository) {
        this.consumerService = consumerService;
        this.queueRepository = queueRepository;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!consumerService.isAutoStartup()) {
            log.info("Automatic consumer startup is disabled; consumers start via the API");
            return;
        }
        List<QueueConfiguration> activeQueues =
                queueRepository.findByStatusIn(List.of(QueueStatus.ACTIVE));
        int started = 0;
        int failed = 0;
        for (QueueConfiguration queue : activeQueues) {
            try {
                consumerService.startIfEnabled(queue, "system");
                started++;
            } catch (RuntimeException ex) {
                failed++;
                log.warn("Could not start consumer for queue '{}' at startup: {}",
                        queue.getName(), ex.getMessage());
            }
        }
        if (failed == 0) {
            log.info("Consumer bootstrap started {} consumer(s) for ACTIVE queues", started);
        } else {
            log.warn("Consumer bootstrap started {} consumer(s), {} failed", started, failed);
        }
    }
}
