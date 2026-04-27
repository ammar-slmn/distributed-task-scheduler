package dev.ammarsalman.tasks.worker.config;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.worker.WorkerApplication;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;

class UnsupportedWorkerModeStartupUnitTest {

    @Test
    void failsWithExplicitUnsupportedModeMessageWhenModeEnvVarIsKafkaOnlyB2() {
        assertThatThrownBy(() -> new SpringApplicationBuilder(WorkerApplication.class)
                        .web(WebApplicationType.NONE)
                        .properties(
                                "spring.main.banner-mode=off",
                                "DB_HOST=localhost",
                                "DB_PORT=5432",
                                "DB_NAME=tasks",
                                "DB_USER=tasks",
                                "DB_PASSWORD=tasks",
                                "KAFKA_BOOTSTRAP_SERVERS=localhost:9092",
                                "KAFKA_PRODUCER_RETRIES=3",
                                "KAFKA_READY_TOPIC_PARTITIONS=1",
                                "KAFKA_EVENTS_TOPIC_PARTITIONS=1",
                                "KAFKA_DLQ_TOPIC_PARTITIONS=1",
                                "KAFKA_TOPIC_REPLICATION_FACTOR=1",
                                "KAFKA_WORKER_GROUP_ID=worker-group",
                                "KAFKA_MAX_POLL_RECORDS=1",
                                "KAFKA_MAX_POLL_INTERVAL_MS=300000",
                                "KAFKA_AUTO_OFFSET_RESET=earliest",
                                "MAX_RETRIES_DEFAULT=5",
                                "RETRY_BACKOFF_BASE_MS=1000",
                                "RETRY_BACKOFF_MULTIPLIER=2.0",
                                "RETRY_BACKOFF_MAX_MS=60000",
                                "RETRY_BACKOFF_JITTER_ENABLED=false",
                                "MODE=KAFKA_ONLY_B2")
                        .run())
                .satisfies(throwable -> {
                    Throwable rootCause = rootCauseOf(throwable);
                    assertThat(rootCause).isInstanceOf(org.springframework.boot.context.properties.bind.validation.BindValidationException.class);
                    assertThat(rootCause.getMessage()).contains(WorkerProperties.UNSUPPORTED_B2_MESSAGE);
                });
    }

    private Throwable rootCauseOf(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
