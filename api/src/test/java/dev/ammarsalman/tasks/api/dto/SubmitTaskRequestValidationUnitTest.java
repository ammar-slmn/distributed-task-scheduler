package dev.ammarsalman.tasks.api.dto;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.common.TaskStatus;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.time.Instant;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SubmitTaskRequestValidationUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private Validator validator;

    @BeforeEach
    void setUp() {
        validator = Validation.buildDefaultValidatorFactory().getValidator();
    }

    @Test
    void rejectsBlankTaskType() {
        SubmitTaskRequest request = new SubmitTaskRequest(" ", objectNode("durationMs", 5000), null, null);

        Set<ConstraintViolation<SubmitTaskRequest>> violations = validator.validate(request);

        assertThat(violations).anyMatch(violation -> "taskType".equals(violation.getPropertyPath().toString()));
    }

    @Test
    void rejectsNullPayload() {
        SubmitTaskRequest request = new SubmitTaskRequest("sleep", null, null, null);

        Set<ConstraintViolation<SubmitTaskRequest>> violations = validator.validate(request);

        assertThat(violations).anyMatch(violation -> "payload".equals(violation.getPropertyPath().toString()));
    }

    @Test
    void rejectsOversizedIdempotencyKey() {
        SubmitTaskRequest request = new SubmitTaskRequest("sleep", objectNode("durationMs", 5000), null, "x".repeat(256));

        Set<ConstraintViolation<SubmitTaskRequest>> violations = validator.validate(request);

        assertThat(violations).anyMatch(violation -> "idempotencyKey".equals(violation.getPropertyPath().toString()));
    }

    @Test
    void deserializesSnakeCaseFields() throws Exception {
        JsonNode requestJson = objectMapper.readTree("""
                {
                  "task_type": "sleep",
                  "payload": {"durationMs": 5000},
                  "scheduled_time": "2026-03-18T09:30:00Z",
                  "idempotency_key": "abc-123"
                }
                """);

        SubmitTaskRequest request = objectMapper.treeToValue(requestJson, SubmitTaskRequest.class);

        assertThat(request.taskType()).isEqualTo("sleep");
        assertThat(request.scheduledTime()).isEqualTo(Instant.parse("2026-03-18T09:30:00Z"));
        assertThat(request.idempotencyKey()).isEqualTo("abc-123");
    }

    @Test
    void serializesSnakeCaseResponseFields() throws Exception {
        Instant now = Instant.parse("2026-03-18T09:30:00Z");
        TaskView taskView = new TaskView(
                42L,
                TaskStatus.QUEUED,
                "sleep",
                objectNode("durationMs", 5000),
                null,
                0,
                5,
                now,
                null,
                null,
                null,
                "abc-123",
                "corr-123",
                now,
                now,
                null,
                null);

        JsonNode json = objectMapper.readTree(objectMapper.writeValueAsBytes(taskView));

        assertThat(json.get("task_type").asText()).isEqualTo("sleep");
        assertThat(json.get("max_retries").asInt()).isEqualTo(5);
        assertThat(json.get("scheduled_time").asText()).isEqualTo("2026-03-18T09:30:00Z");
        assertThat(json.get("idempotency_key").asText()).isEqualTo("abc-123");
        assertThat(json.get("correlation_id").asText()).isEqualTo("corr-123");
    }

    private com.fasterxml.jackson.databind.JsonNode objectNode(String fieldName, int value) {
        return objectMapper.createObjectNode().put(fieldName, value);
    }
}
