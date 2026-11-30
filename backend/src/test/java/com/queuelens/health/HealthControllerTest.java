package com.queuelens.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthEndpoint;
import org.springframework.boot.actuate.health.Status;
import org.springframework.test.web.servlet.MockMvc;

import com.queuelens.queue.QueueConfigurationRepository;

@WebMvcTest(controllers = HealthController.class)class HealthControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private HealthEndpoint healthEndpoint;

    private static org.springframework.security.test.web.servlet.request
            .SecurityMockMvcRequestPostProcessors.UserRequestPostProcessor user() {
        return org.springframework.security.test.web.servlet.request
                .SecurityMockMvcRequestPostProcessors.user("tester").roles("USER");
    }

    @Test
    void returns200WhenUp() throws Exception {
        when(healthEndpoint.health())
                .thenReturn(Health.up().withDetail("migrations", Map.of("applied", 1)).build());

        mockMvc.perform(get("/api/health").with(user()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.details.migrations.applied").value(1));
    }

    @Test
    void returns503WhenDown() throws Exception {
        when(healthEndpoint.health())
                .thenReturn(Health.down().withDetail("reason", "broker unreachable").build());

        mockMvc.perform(get("/api/health").with(user()))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"));
    }

    @Test
    void healthIndicatorReportsMigrationStateAndQueueCounts() {
        QueueConfigurationRepository repository = org.mockito.Mockito.mock(
                QueueConfigurationRepository.class);
        when(repository.countByStatus(com.queuelens.queue.QueueStatus.ACTIVE)).thenReturn(3L);
        when(repository.countByStatus(com.queuelens.queue.QueueStatus.PAUSED)).thenReturn(1L);

        QueueLensHealthIndicator indicator = new QueueLensHealthIndicator(repository,
                () -> Map.of("applied", 2, "pending", 0));

        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails().get("migrations")).isEqualTo(Map.of("applied", 2, "pending", 0));
        assertThat(health.getDetails().get("queues")).isEqualTo(
                Map.of("active", 3L, "paused", 1L, "total", 4L));
    }

    @Test
    void healthIndicatorReportsDownWhenDatabaseUnreachable() {
        QueueConfigurationRepository repository = org.mockito.Mockito.mock(
                QueueConfigurationRepository.class);
        when(repository.countByStatus(com.queuelens.queue.QueueStatus.ACTIVE))
                .thenThrow(new org.springframework.dao.DataAccessResourceFailureException("db gone"));

        QueueLensHealthIndicator indicator = new QueueLensHealthIndicator(repository,
                () -> Map.of("applied", 2));

        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails().get("database").toString()).contains("db gone");
    }
}
