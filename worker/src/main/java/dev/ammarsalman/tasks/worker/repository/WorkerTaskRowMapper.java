package dev.ammarsalman.tasks.worker.repository;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import org.springframework.jdbc.core.RowMapper;

final class WorkerTaskRowMapper implements RowMapper<WorkerTaskRecord> {

    private final ObjectMapper objectMapper;

    WorkerTaskRowMapper(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public WorkerTaskRecord mapRow(ResultSet resultSet, int rowNum) throws SQLException {
        return new WorkerTaskRecord(
                resultSet.getLong("id"),
                TaskStatus.valueOf(resultSet.getString("status")),
                resultSet.getString("task_type"),
                readJson(resultSet, "payload"),
                readJson(resultSet, "result"),
                resultSet.getInt("attempts"),
                resultSet.getInt("max_retries"),
                readInstant(resultSet, "scheduled_time"),
                readInstant(resultSet, "dispatched_at"),
                resultSet.getString("lease_owner"),
                readInstant(resultSet, "lease_expires_at"),
                readInstant(resultSet, "heartbeat_at"),
                resultSet.getString("last_error"),
                readDeadReason(resultSet),
                resultSet.getString("correlation_id"),
                readInstant(resultSet, "created_at"),
                readInstant(resultSet, "updated_at"),
                readInstant(resultSet, "started_at"),
                readInstant(resultSet, "finished_at"),
                resultSet.getBoolean("due_now"),
                resultSet.getBoolean("lease_active"));
    }

    private JsonNode readJson(ResultSet resultSet, String columnName) throws SQLException {
        String value = resultSet.getString(columnName);
        if (value == null) {
            return null;
        }

        try {
            return objectMapper.readTree(value);
        } catch (IOException exception) {
            throw new SQLException("Failed to parse JSON column '%s'".formatted(columnName), exception);
        }
    }

    private Instant readInstant(ResultSet resultSet, String columnName) throws SQLException {
        OffsetDateTime value = resultSet.getObject(columnName, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    private DeadReason readDeadReason(ResultSet resultSet) throws SQLException {
        String value = resultSet.getString("dead_reason");
        return value == null ? null : DeadReason.valueOf(value);
    }
}
