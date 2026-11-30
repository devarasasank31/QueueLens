package com.queuelens.queue;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * End-to-end tests for the queue configuration API against real PostgreSQL
 * (Flyway migrations + Hibernate validation included).
 */
@AutoConfigureMockMvc
class QueueApiTest extends AbstractIntegrationTest {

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
    void createReturns201WithDocumentedDefaults() throws Exception {
        mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"orders\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("orders"))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.prefetchCount").value(10))
                .andExpect(jsonPath("$.consumerConcurrency").value(1))
                .andExpect(jsonPath("$.processingDelayMs").value(0))
                .andExpect(jsonPath("$.deadLetterEnabled").value(true))
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.createdAt").isNotEmpty());
    }

    @Test
    void createRejectsDuplicateQueueNameWith409() throws Exception {
        mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"payments\"}"))
                .andExpect(status().isCreated());

        mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"payments\"}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"))
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("already exists")));
    }

    @Test
    void createRejectsInvalidNameWith400AndViolationDetail() throws Exception {
        mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Not A Valid Name\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.violations[0].field").value("name"));
    }

    @Test
    void getReturns404ForUnknownQueue() throws Exception {
        mockMvc.perform(get("/api/queues/{id}", UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    void updateChangesOnlyProvidedFields() throws Exception {
        UUID id = createQueue("{\"name\":\"checkout\",\"prefetchCount\":5}");

        mockMvc.perform(put("/api/queues/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"prefetchCount\":42,\"description\":\"updated\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.prefetchCount").value(42))
                .andExpect(jsonPath("$.description").value("updated"))
                // untouched fields keep their original values
                .andExpect(jsonPath("$.consumerConcurrency").value(1))
                .andExpect(jsonPath("$.deadLetterEnabled").value(true));
    }

    @Test
    void listFiltersBySearchAndStatusAndPaginates() throws Exception {
        createQueue("{\"name\":\"alpha-one\"}");
        createQueue("{\"name\":\"beta-two\"}");
        createQueue("{\"name\":\"gamma-three\",\"description\":\"alpha-ish queue\"}");

        mockMvc.perform(get("/api/queues").param("search", "alpha"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(2))
                .andExpect(jsonPath("$.content.length()").value(2));

        mockMvc.perform(get("/api/queues").param("status", "ACTIVE"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(3));

        mockMvc.perform(get("/api/queues").param("page", "0").param("size", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(2))
                .andExpect(jsonPath("$.totalElements").value(3))
                .andExpect(jsonPath("$.totalPages").value(2));
    }

    @Test
    void listRejectsUnknownStatusFilterWith400() throws Exception {
        mockMvc.perform(get("/api/queues").param("status", "BOGUS"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Unknown status")));
    }

    @Test
    void deleteRemovesEmptyQueue() throws Exception {
        UUID id = createQueue("{\"name\":\"scratch\"}");

        mockMvc.perform(delete("/api/queues/{id}", id))
                .andExpect(status().isNoContent());

        mockMvc.perform(get("/api/queues/{id}", id))
                .andExpect(status().isNotFound());
    }

    @Test
    void deleteConflictsWhileQueueStillHasMessages() throws Exception {
        UUID id = createQueue("{\"name\":\"busy\"}");
        QueueConfiguration queue = queueRepository.findById(id).orElseThrow();
        messageRecordRepository.save(new MessageRecord(
                queue, UUID.randomUUID().toString(), "idem-1", "{}", Instant.now()));

        mockMvc.perform(delete("/api/queues/{id}", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("still contains messages")));

        // the queue must still exist afterwards
        mockMvc.perform(get("/api/queues/{id}", id))
                .andExpect(status().isOk());
    }

    @Test
    void deleteReturns404ForUnknownQueue() throws Exception {
        mockMvc.perform(delete("/api/queues/{id}", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    private UUID createQueue(String body) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated())
                .andReturn();
        JsonNode node = objectMapper.readTree(result.getResponse().getContentAsString());
        return UUID.fromString(node.get("id").asText());
    }
}
