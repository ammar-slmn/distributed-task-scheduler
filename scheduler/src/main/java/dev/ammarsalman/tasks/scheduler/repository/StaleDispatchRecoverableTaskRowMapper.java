package dev.ammarsalman.tasks.scheduler.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import org.springframework.jdbc.core.RowMapper;

final class StaleDispatchRecoverableTaskRowMapper implements RowMapper<StaleDispatchRecoverableTaskRecord> {

    @Override
    public StaleDispatchRecoverableTaskRecord mapRow(ResultSet resultSet, int rowNum) throws SQLException {
        return new StaleDispatchRecoverableTaskRecord(
                resultSet.getLong("id"),
                resultSet.getString("task_type"),
                resultSet.getString("correlation_id"),
                toInstant(resultSet.getTimestamp("dispatched_at")));
    }

    private Instant toInstant(Timestamp timestamp) {
        return timestamp == null ? null : timestamp.toInstant();
    }
}
