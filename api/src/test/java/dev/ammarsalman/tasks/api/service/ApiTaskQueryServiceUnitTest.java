package dev.ammarsalman.tasks.api.service;

import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.storedTaskRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ApiTaskQueryServiceUnitTest {

    @Test
    void getTaskReturnsMappedView() {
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

    private StoredTaskRecord storedTask() {
        return storedTaskRecord().withCorrelationId("corr-123").build();
    }
}
