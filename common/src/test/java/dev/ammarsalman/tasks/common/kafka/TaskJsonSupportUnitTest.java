package dev.ammarsalman.tasks.common.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

class TaskJsonSupportUnitTest {

    private static final String TOPIC_NAME = "tasks.v1.test";
    private static final String EVENT_ID = "event-1";
    private static final Instant OCCURRED_AT = Instant.parse("2026-03-11T20:00:00Z");

    @Test
    void serializesAndDeserializesReadyTaskMessages() throws Exception {
        ReadyTaskMessage original = new ReadyTaskMessage(42L, "sleep", "corr-1", OCCURRED_AT);

        String json = TaskJsonSupport.newObjectMapper().writeValueAsString(original);
        ReadyTaskMessage roundTrip = TaskJsonSupport.newObjectMapper().readValue(json, ReadyTaskMessage.class);

        assertThat(json).contains("\"publishedAt\":\"2026-03-11T20:00:00Z\"");
        assertThat(roundTrip).isEqualTo(original);
    }

    @Test
    void ignoresUnknownFieldsForVersionedEvolution() throws Exception {
        String json = """
                {
                  \"taskId\": 7,
                  \"taskType\": \"cpu_burn\",
                  \"correlationId\": \"corr-2\",
                  \"publishedAt\": \"2026-03-11T20:00:00Z\",
                  \"futureField\": \"ignored\"
                }
                """;

        ReadyTaskMessage message = TaskJsonSupport.newObjectMapper().readValue(json, ReadyTaskMessage.class);

        assertThat(message.taskId()).isEqualTo(7L);
        assertThat(message.taskType()).isEqualTo("cpu_burn");
    }

    @Test
    void serializesAuditMessages() throws Exception {
        TaskEventMessage eventMessage = new TaskEventMessage(
                EVENT_ID,
                EventType.TASK_SUBMITTED,
                9L,
                TaskStatus.QUEUED,
                0,
                "corr-3",
                "api",
                OCCURRED_AT);
        TaskDlqMessage dlqMessage = new TaskDlqMessage(
                11L,
                "poison_fail",
                DeadReason.UNKNOWN,
                "boom",
                3,
                5,
                "corr-4",
                Instant.parse("2026-03-11T20:00:05Z"));

        String eventJson = TaskJsonSupport.newObjectMapper().writeValueAsString(eventMessage);
        String dlqJson = TaskJsonSupport.newObjectMapper().writeValueAsString(dlqMessage);

        assertThat(TaskJsonSupport.newObjectMapper().readValue(eventJson, TaskEventMessage.class)).isEqualTo(eventMessage);
        assertThat(TaskJsonSupport.newObjectMapper().readValue(dlqJson, TaskDlqMessage.class)).isEqualTo(dlqMessage);
    }

    @Test
    void serializerDoesNotAddTypeHeaders() {
        JsonSerializer<ReadyTaskMessage> serializer = TaskJsonSupport.newSerializer();
        Headers headers = new RecordHeaders();

        byte[] payload = serializer.serialize(TOPIC_NAME, headers, new ReadyTaskMessage(1L, "sleep", "corr", OCCURRED_AT));

        assertThat(new String(payload, StandardCharsets.UTF_8)).contains("\"taskId\":1");
        assertThat(headers.toArray()).isEmpty();
    }

    @Test
    void deserializerReadsPayloadsWithoutTypeHeaders() {
        JsonSerializer<ReadyTaskMessage> serializer = TaskJsonSupport.newSerializer();
        JsonDeserializer<ReadyTaskMessage> deserializer = TaskJsonSupport.newDeserializer(ReadyTaskMessage.class);
        Headers headers = new RecordHeaders();

        byte[] payload = serializer.serialize(TOPIC_NAME, headers, new ReadyTaskMessage(3L, "cpu", "corr-5", OCCURRED_AT));
        ReadyTaskMessage message = deserializer.deserialize(TOPIC_NAME, headers, payload);

        assertThat(message).isEqualTo(new ReadyTaskMessage(3L, "cpu", "corr-5", OCCURRED_AT));
    }
}
