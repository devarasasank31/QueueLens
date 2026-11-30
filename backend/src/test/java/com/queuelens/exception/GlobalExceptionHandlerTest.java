package com.queuelens.exception;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors;
import org.springframework.test.web.servlet.MockMvc;

import com.queuelens.ExceptionTestController;
import com.queuelens.common.PageResponse;

/**
 * Verifies the central error envelope contract: status mapping, stable codes,
 * field violations, and that unexpected errors never leak internals.
 */
@WebMvcTest(controllers = ExceptionTestController.class)
class GlobalExceptionHandlerTest {

    @Autowired
    private MockMvc mockMvc;

    /** Authenticated principal for slice tests (security config lands later). */
    private static SecurityMockMvcRequestPostProcessors.UserRequestPostProcessor user() {
        return SecurityMockMvcRequestPostProcessors.user("tester").roles("USER");
    }

    @Test
    void mapsNotFoundTo404WithStableCode() throws Exception {
        mockMvc.perform(get("/probe/missing").with(user()).with(SecurityMockMvcRequestPostProcessors.csrf()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"))
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.path").value("/probe/missing"))
                .andExpect(jsonPath("$.timestamp").exists());
    }

    @Test
    void mapsConflictTo409() throws Exception {
        mockMvc.perform(get("/probe/conflict").with(user()).with(SecurityMockMvcRequestPostProcessors.csrf()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"));
    }

    @Test
    void mapsDataIntegrityViolationTo409() throws Exception {
        mockMvc.perform(get("/probe/data-conflict").with(user()).with(SecurityMockMvcRequestPostProcessors.csrf()))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("DATA_CONFLICT"))
                .andExpect(jsonPath("$.status").value(409));
    }

    @Test
    void mapsBusinessRuleTo422() throws Exception {        mockMvc.perform(get("/probe/business").with(user()).with(SecurityMockMvcRequestPostProcessors.csrf()))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("BUSINESS_RULE_VIOLATION"));
    }

    @Test
    void mapsRateLimitTo429() throws Exception {
        mockMvc.perform(get("/probe/limited").with(user()).with(SecurityMockMvcRequestPostProcessors.csrf()))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.code").value("RATE_LIMITED"));
    }

    @Test
    void returnsFieldViolationsForInvalidBody() throws Exception {
        mockMvc.perform(post("/probe/validate")
                        .with(user()).with(SecurityMockMvcRequestPostProcessors.csrf())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.violations[0].field").value("name"))
                .andExpect(jsonPath("$.violations[0].message").isNotEmpty());
    }

    @Test
    void rejectsMalformedJsonWithoutLeakingInternals() throws Exception {
        mockMvc.perform(post("/probe/validate")
                        .with(user()).with(SecurityMockMvcRequestPostProcessors.csrf())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{not-json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_REQUEST"))
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("Exception"))));
    }

    @Test
    void masksUnexpectedExceptions() throws Exception {
        mockMvc.perform(get("/probe/boom").with(user()).with(SecurityMockMvcRequestPostProcessors.csrf()))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("INTERNAL_ERROR"))
                .andExpect(jsonPath("$.message").value("An unexpected error occurred"))
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("secret-token-should-not-leak"))));
    }

    @Test
    void pageResponseSerializationShape() {
        PageResponse<String> page = PageResponse.of(List.of("a", "b"), 0, 2, 5);
        assertThat(page.totalElements()).isEqualTo(5);
        assertThat(page.totalPages()).isEqualTo(3);
        assertThat(page.last()).isFalse();
    }

    @Test
    void unknownApiPathReturns404Envelope() throws Exception {
        mockMvc.perform(get("/api/does-not-exist").with(user()).with(SecurityMockMvcRequestPostProcessors.csrf()))
                .andExpect(status().isNotFound());
    }
}
