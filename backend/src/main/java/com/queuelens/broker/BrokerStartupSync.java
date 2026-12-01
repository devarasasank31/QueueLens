package com.queuelens.broker;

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
 * Declares broker topology for every non-deleted queue when the application
 * starts, so that queues created while the broker was unreachable (or before
 * this feature existed) become publishable again without manual repair.
 *
 * <p>Declaration is best-effort: a broker outage at boot is logged and the
 * application still starts — publishes then fail with 503 until the broker
 * returns, and the next restart (or queue restore) re-declares the topology.</p>
 *
 * <p>Ordered first among runners so {@link com.queuelens.consumer.ConsumerBootstrap}
 * attaches listeners only after the work queues exist.</p>
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class BrokerStartupSync implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(BrokerStartupSync.class);

    private final QueueConfigurationRepository queueRepository;
    private final BrokerTopology topology;

    public BrokerStartupSync(QueueConfigurationRepository queueRepository,
                             BrokerTopology topology) {
        this.queueRepository = queueRepository;
        this.topology = topology;
    }

    @Override
    public void run(ApplicationArguments args) {
        List<QueueConfiguration> queues = queueRepository.findByStatusIn(
                List.of(QueueStatus.ACTIVE, QueueStatus.PAUSED, QueueStatus.DELETED));
        int declared = 0;
        int failed = 0;
        for (QueueConfiguration queue : queues) {
            if (topology.tryDeclare(queue.getName())) {
                declared++;
            } else {
                failed++;
                log.warn("Could not declare broker topology for queue '{}' at startup",
                        queue.getName());
            }
        }
        if (failed == 0) {
            log.info("Broker startup sync declared topology for {} queue(s)", declared);
        } else {
            log.warn("Broker startup sync declared topology for {} queue(s), {} failed",
                    declared, failed);
        }
    }
}
