package dev.ammarsalman.tasks.api.support;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.api.config.ApiProperties;
import dev.ammarsalman.tasks.api.metrics.ApiMetrics;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

public final class ApiServiceTestSupport {

    private static final Instant DEFAULT_TIMESTAMP = Instant.parse("2026-03-26T10:15:30Z");
    private static final com.fasterxml.jackson.databind.ObjectMapper OBJECT_MAPPER = TaskJsonSupport.newObjectMapper();

    private ApiServiceTestSupport() {
    }

    public static Clock fixedClock() {
        return Clock.fixed(DEFAULT_TIMESTAMP, ZoneOffset.UTC);
    }

    public static SimpleMeterRegistry newMeterRegistry() {
        return new SimpleMeterRegistry();
    }

    public static ApiMetrics newApiMetrics() {
        return new ApiMetrics(newMeterRegistry());
    }

    public static ApiProperties apiProperties() {
        ApiProperties apiProperties = new ApiProperties();
        apiProperties.setMode(ExecutionMode.HYBRID_LEASED);
        apiProperties.setMaxRetriesDefault(5);
        return apiProperties;
    }

    public static StoredTaskRecordBuilder storedTaskRecord() {
        return new StoredTaskRecordBuilder();
    }

    public static final class StoredTaskRecordBuilder {

        private long id = 42L;
        private TaskStatus status = TaskStatus.QUEUED;
        private String taskType = "sleep";
        private String payload = "{\"durationMs\":5000}";
        private String result;
        private int attempts;
        private int maxRetries = 5;
        private Instant requestedScheduledTime;
        private Instant scheduledTime = DEFAULT_TIMESTAMP;
        private Instant dispatchedAt;
        private String leaseOwner;
        private Instant leaseExpiresAt;
        private Instant heartbeatAt;
        private String lastError;
        private DeadReason deadReason;
        private String idempotencyKey = "idem-123";
        private String correlationId = "corr-existing";
        private Instant createdAt = DEFAULT_TIMESTAMP;
        private Instant updatedAt = DEFAULT_TIMESTAMP;
        private Instant startedAt;
        private Instant finishedAt;

        public StoredTaskRecordBuilder withId(long id) {
            this.id = id;
            return this;
        }

        public StoredTaskRecordBuilder withStatus(TaskStatus status) {
            this.status = status;
            return this;
        }

        public StoredTaskRecordBuilder withTaskType(String taskType) {
            this.taskType = taskType;
            return this;
        }

        public StoredTaskRecordBuilder withPayload(String payload) {
            this.payload = payload;
            return this;
        }

        public StoredTaskRecordBuilder withResult(String result) {
            this.result = result;
            return this;
        }

        public StoredTaskRecordBuilder withRequestedScheduledTime(Instant requestedScheduledTime) {
            this.requestedScheduledTime = requestedScheduledTime;
            return this;
        }

        public StoredTaskRecordBuilder withScheduledTime(Instant scheduledTime) {
            this.scheduledTime = scheduledTime;
            return this;
        }

        public StoredTaskRecordBuilder withDispatchedAt(Instant dispatchedAt) {
            this.dispatchedAt = dispatchedAt;
            return this;
        }

        public StoredTaskRecordBuilder withIdempotencyKey(String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        public StoredTaskRecordBuilder withCorrelationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public StoredTaskRecordBuilder withDeadReason(DeadReason deadReason) {
            this.deadReason = deadReason;
            return this;
        }

        public StoredTaskRecordBuilder withLeaseExpiresAt(Instant leaseExpiresAt) {
            this.leaseExpiresAt = leaseExpiresAt;
            this.leaseOwner = leaseExpiresAt == null ? null : "worker-1";
            this.heartbeatAt = leaseExpiresAt == null ? null : leaseExpiresAt.minusSeconds(5);
            return this;
        }

        public StoredTaskRecordBuilder withLastError(String lastError) {
            this.lastError = lastError;
            return this;
        }

        public StoredTaskRecordBuilder withFinishedAt(Instant finishedAt) {
            this.finishedAt = finishedAt;
            return this;
        }

        public StoredTaskRecordBuilder withCreatedAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public StoredTaskRecordBuilder withUpdatedAt(Instant updatedAt) {
            this.updatedAt = updatedAt;
            return this;
        }

        public StoredTaskRecord build() {
            return new StoredTaskRecord(
                    id,
                    status,
                    taskType,
                    jsonNode(payload),
                    result == null ? null : jsonNode(result),
                    attempts,
                    maxRetries,
                    requestedScheduledTime,
                    scheduledTime,
                    dispatchedAt,
                    leaseOwner,
                    leaseExpiresAt,
                    heartbeatAt,
                    lastError,
                    deadReason,
                    idempotencyKey,
                    correlationId,
                    createdAt,
                    updatedAt,
                    startedAt,
                    finishedAt);
        }

        private JsonNode jsonNode(String json) {
            try {
                return OBJECT_MAPPER.readTree(json);
            } catch (JsonProcessingException exception) {
                throw new IllegalArgumentException("Invalid test JSON: " + json, exception);
            }
        }
    }
}
