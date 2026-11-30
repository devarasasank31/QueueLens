package com.queuelens.message;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.queue.QueueConfigurationRepository;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Message browsing: state filters, free-text search, stable pagination, and
 * queue-scoped detail lookups.
 */
@AutoConfigureMockMvc
class MessageBrowseTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private QueueConfigurationRepository queueRepository;

    @Autowired
    private MessageRecordRepository messageRecordRepository;

    @BeforeEach
    void resetQueueState() {
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void listFiltersByStateAndSearchesKeyAndPayload() throws Exception {
        UUID queueId = createQueue("browse-filter");
        publish(queueId, "alpha-1", "{\"sku\":\"AAA\"}");
        String betaId = publish(queueId, "beta-2", "{\"sku\":\"BBB\"}");
        publish(queueId, "alpha-3", "{\"sku\":\"CCC\"}");

        MessageRecord beta = messageRecordRepository.findById(UUID.fromString(betaId)).orElseThrow();
        beta.setState(MessageState.ACKNOWLEDGED);
        beta.setAcknowledgedAt(Instant.now());
        messageRecordRepository.saveAndFlush(beta);

        mockMvc.perform(get("/api/queues/{id}/messages", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(3));

        mockMvc.perform(get("/api/queues/{id}/messages", queueId).param("state", "ACKNOWLEDGED"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].idempotencyKey").value("beta-2"))
                .andExpect(jsonPath("$.content[0].state").value("ACKNOWLEDGED"));

        mockMvc.perform(get("/api/queues/{id}/messages", queueId).param("state", "PUBLISHED"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(2));

        // search matches the idempotency key (case-insensitive)
        mockMvc.perform(get("/api/queues/{id}/messages", queueId).param("search", "ALPHA"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(2));

        // search matches the payload
        mockMvc.perform(get("/api/queues/{id}/messages", queueId).param("search", "BBB"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].idempotencyKey").value("beta-2"));
    }

    @Test
    void paginationCoversEveryMessageExactlyOnce() throws Exception {
        UUID queueId = createQueue("browse-pages");
        for (int i = 1; i <= 5; i++) {
            publish(queueId, "page-" + i, "{}");
        }

        Set<String> seenIds = new HashSet<>();
        int pages = 0;
        for (int page = 0; page < 3; page++) {
            MvcResult result = mockMvc.perform(get("/api/queues/{id}/messages", queueId)
                            .param("page", String.valueOf(page))
                            .param("size", "2"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.totalElements").value(5))
                    .andExpect(jsonPath("$.totalPages").value(3))
                    .andReturn();
            JsonNode body = read(result);
            JsonNode content = body.get("content");
            pages++;
            org.assertj.core.api.Assertions.assertThat(content.size())
                    .as("page %d size", page)
                    .isEqualTo(page == 2 ? 1 : 2);
            for (JsonNode node : content) {
                org.assertj.core.api.Assertions.assertThat(seenIds.add(node.get("id").asText()))
                        .isTrue();
            }
        }
        org.assertj.core.api.Assertions.assertThat(pages).isEqualTo(3);
        org.assertj.core.api.Assertions.assertThat(seenIds).hasSize(5);
    }

    @Test
    void listRejectsUnknownStateWith400() throws Exception {
        UUID queueId = createQueue("browse-bad-state");

        mockMvc.perform(get("/api/queues/{id}/messages", queueId).param("state", "BOGUS"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Unknown state")));
    }

    @Test
    void listReturns404ForUnknownQueue() throws Exception {
        mockMvc.perform(get("/api/queues/{id}/messages", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    @Test
    void detailReturnsFullMessage() throws Exception {
        UUID queueId = createQueue("browse-detail");
        String id = publish(queueId, "detail-key", "{\"hello\":\"world\"}");

        mockMvc.perform(get("/api/queues/{id}/messages/{messageId}", queueId, id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.queueId").value(queueId.toString()))
                .andExpect(jsonPath("$.idempotencyKey").value("detail-key"))
                .andExpect(jsonPath("$.payload").value("{\"hello\":\"world\"}"))
                .andExpect(jsonPath("$.state").value("PUBLISHED"))
                .andExpect(jsonPath("$.attemptCount").value(0))
                .andExpect(jsonPath("$.publishedAt").isNotEmpty());
    }

    @Test
    void detailIs404WhenMessageBelongsToAnotherQueue() throws Exception {
        UUID queueA = createQueue("browse-a");
        UUID queueB = createQueue("browse-b");
        String id = publish(queueA, "only-in-a", "{}");

        // the message exists, but not inside queue B
        mockMvc.perform(get("/api/queues/{id}/messages/{messageId}", queueB, id))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    private JsonNode read(MvcResult result) throws Exception {
        return objectMapper.readTree(result.getResponse().getContentAsString());
    }

    private String publish(UUID queueId, String key, String payload) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"" + key + "\",\"payload\":\""
                                + payload.replace("\"", "\\\"") + "\"}"))
                .andExpect(status().isCreated())
                .andReturn();
        return read(result).get("id").asText();
    }

    private UUID createQueue(String name) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"" + name + "\"}"))
                .andExpect(status().isCreated())
                .andReturn();
        return UUID.fromString(read(result).get("id").asText());
    }
}
