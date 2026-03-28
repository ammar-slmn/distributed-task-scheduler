package dev.ammarsalman.tasks.api.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

class TaskRecordRepositoryUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Test
    void insertFailsWhenQueryDoesNotReturnPersistedRow() throws Exception {
        NamedParameterJdbcTemplate jdbcTemplate = mock(NamedParameterJdbcTemplate.class);
        when(jdbcTemplate.query(anyString(), any(MapSqlParameterSource.class), any(RowMapper.class))).thenReturn(List.of());

        TaskRecordRepository repository = new TaskRecordRepository(jdbcTemplate);

        assertThatThrownBy(() -> repository.insert(new NewTaskRecord(
                        "sleep",
                        objectMapper.readTree("{\"durationMs\":5000}"),
                        Instant.parse("2026-03-26T10:15:30Z"),
                        "idem-123",
                        "corr-123",
                        5)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Insert did not return a persisted task row");
    }

    @Test
    void findByIdReturnsEmptyWhenNoRowIsReturned() {
        NamedParameterJdbcTemplate jdbcTemplate = mock(NamedParameterJdbcTemplate.class);
        when(jdbcTemplate.query(anyString(), any(MapSqlParameterSource.class), any(RowMapper.class))).thenReturn(List.of());

        TaskRecordRepository repository = new TaskRecordRepository(jdbcTemplate);

        assertThat(repository.findById(42L)).isEmpty();
    }
}
