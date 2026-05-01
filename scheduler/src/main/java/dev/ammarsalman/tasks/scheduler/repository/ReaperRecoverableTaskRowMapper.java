package dev.ammarsalman.tasks.scheduler.repository;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import org.springframework.jdbc.core.RowMapper;

final class ReaperRecoverableTaskRowMapper implements RowMapper<ReaperRecoverableTaskRecord> {

    @Override
    public ReaperRecoverableTaskRecord mapRow(ResultSet resultSet, int rowNum) throws SQLException {
        return new ReaperRecoverableTaskRecord(
                resultSet.getLong("id"),
                TaskStatus.valueOf(resultSet.getString("status")),
                resultSet.getString("task_type"),
                resultSet.getInt("attempts"),
                resultSet.getInt("max_retries"),
                toInstant(resultSet.getTimestamp("scheduled_time")),
                resultSet.getString("lease_owner"),
                toInstant(resultSet.getTimestamp("lease_expires_at")),
                toInstant(resultSet.getTimestamp("heartbeat_at")),
                resultSet.getString("last_error"),
                deadReason(resultSet.getString("dead_reason")),
                resultSet.getString("correlation_id"),
                toInstant(resultSet.getTimestamp("dead_side_effects_pending_at")),
                toInstant(resultSet.getTimestamp("created_at")),
                toInstant(resultSet.getTimestamp("finished_at")),
                resultSet.getBoolean("due_now"));
    }

    private Instant toInstant(Timestamp timestamp) {
        return timestamp == null ? null : timestamp.toInstant();
    }

    private DeadReason deadReason(String value) {
        return value == null ? null : DeadReason.valueOf(value);
    }
}
