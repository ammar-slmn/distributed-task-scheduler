package dev.ammarsalman.tasks.scheduler.repository;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class TaskDispatchRepository {

    private static final String CLAIM_DUE_TASKS_SQL = loadSql("db/queries/scheduler/task_claim_due.sql");
    private static final String FIND_TASK_BY_ID_SQL = loadSql("db/queries/scheduler/task_lookup_by_id.sql");

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final DispatchableTaskRowMapper rowMapper = new DispatchableTaskRowMapper();

    public TaskDispatchRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional
    public List<DispatchableTaskRecord> claimDueTasks(int claimBatchSize) {
        return jdbcTemplate.query(
                CLAIM_DUE_TASKS_SQL,
                new MapSqlParameterSource("claim_batch_size", claimBatchSize),
                rowMapper);
    }

    public Optional<DispatchableTaskRecord> findById(long taskId) {
        return jdbcTemplate.query(
                        FIND_TASK_BY_ID_SQL,
                        new MapSqlParameterSource("id", taskId),
                        rowMapper)
                .stream()
                .findFirst();
    }

    private static String loadSql(String resourcePath) {
        try (InputStream inputStream = new ClassPathResource(resourcePath).getInputStream()) {
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to load SQL resource: " + resourcePath, exception);
        }
    }
}
