package dev.ammarsalman.tasks.worker.repository;

import dev.ammarsalman.tasks.common.TaskStatus;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class TaskLookupRepository {

    private final JdbcTemplate jdbcTemplate;

    public TaskLookupRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public Optional<TaskStatus> findStatusById(long taskId) {
        return jdbcTemplate.query(
                        "SELECT status FROM tasks WHERE id = ?",
                        (resultSet, rowNum) -> TaskStatus.valueOf(resultSet.getString("status")),
                        taskId)
                .stream()
                .findFirst();
    }
}
