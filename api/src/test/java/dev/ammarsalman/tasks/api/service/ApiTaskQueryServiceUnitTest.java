package dev.ammarsalman.tasks.api.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ApiTaskQueryServiceUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Test
    void getTaskReturnsMappedView() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        when(repository.findById(42L)).thenReturn(Optional.of(storedTask()));

        ApiTaskQueryService service = new ApiTaskQueryService(repository, new TaskViewMapper());

        assertThat(service.getTask(42L).id()).isEqualTo(42L);
        assertThat(service.getTask(42L).correlationId()).isEqualTo("corr-123");
        assertThat(service.getTask(42L).scheduledTime()).isNull();
    }

    @Test
    void getTaskThrowsWhenTaskDoesNotExist() {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        when(repository.findById(42L)).thenReturn(Optional.empty());

        ApiTaskQueryService service = new ApiTaskQueryService(repository, new TaskViewMapper());

        assertThatThrownBy(() -> service.getTask(42L)).isInstanceOf(TaskNotFoundException.class);
    }

    private StoredTaskRecord storedTask() throws Exception {
        Instant now = Instant.parse("2026-03-26T10:15:30Z");
        return new StoredTaskRecord(
                42L,
                TaskStatus.QUEUED,
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                null,
                0,
                5,
                null,
                now,
                null,
                null,
                null,
                null,
                null,
                null,
                "idem-123",
                "corr-123",
                now,
                now,
                null,
                null);
    }
}
