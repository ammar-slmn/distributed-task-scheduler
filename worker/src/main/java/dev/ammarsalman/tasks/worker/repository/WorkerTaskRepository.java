package dev.ammarsalman.tasks.worker.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class WorkerTaskRepository {

    private static final String FIND_TASK_BY_ID_SQL = loadSql("db/queries/worker/task_lookup_by_id.sql");
    private static final String ACQUIRE_TASK_FOR_EXECUTION_SQL = loadSql("db/queries/worker/task_acquire_for_execution.sql");
    private static final String RENEW_TASK_LEASE_SQL = loadSql("db/queries/worker/task_renew_lease.sql");
    private static final String FINALIZE_TASK_SUCCESS_SQL = loadSql("db/queries/worker/task_finalize_success.sql");
    private static final String TRANSITION_TASK_TO_RETRYING_SQL = loadSql("db/queries/worker/task_transition_retrying.sql");
    private static final String TRANSITION_TASK_TO_DEAD_SQL = loadSql("db/queries/worker/task_transition_dead.sql");
    private static final String B2_START_EXECUTION_SQL = loadSql("db/queries/worker/task_b2_start_execution.sql");
    private static final String B2_FINALIZE_TASK_SUCCESS_SQL = loadSql("db/queries/worker/task_b2_finalize_success.sql");
    private static final String B2_TRANSITION_TASK_TO_RETRYING_SQL = loadSql("db/queries/worker/task_b2_transition_retrying.sql");
    private static final String B2_TRANSITION_TASK_TO_DEAD_SQL = loadSql("db/queries/worker/task_b2_transition_dead.sql");

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final WorkerTaskRowMapper rowMapper;

    public WorkerTaskRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = TaskJsonSupport.newObjectMapper();
        this.rowMapper = new WorkerTaskRowMapper(objectMapper);
    }

    public Optional<WorkerTaskRecord> findById(long taskId) {
        return jdbcTemplate.query(
                        FIND_TASK_BY_ID_SQL,
                        new MapSqlParameterSource("id", taskId),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> acquireForExecution(long taskId, String leaseOwner, int leaseDurationSeconds) {
        return jdbcTemplate.query(
                        ACQUIRE_TASK_FOR_EXECUTION_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("lease_owner", leaseOwner)
                                .addValue("lease_duration_seconds", leaseDurationSeconds),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> b2StartExecution(long taskId) {
        return jdbcTemplate.query(
                        B2_START_EXECUTION_SQL,
                        new MapSqlParameterSource("id", taskId),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> renewLease(long taskId, String leaseOwner, int leaseDurationSeconds) {
        return jdbcTemplate.query(
                        RENEW_TASK_LEASE_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("lease_owner", leaseOwner)
                                .addValue("lease_duration_seconds", leaseDurationSeconds),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> finalizeSuccess(long taskId, String leaseOwner, JsonNode result) {
        return jdbcTemplate.query(
                        FINALIZE_TASK_SUCCESS_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("lease_owner", leaseOwner)
                                .addValue("result", writeJson(result)),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> b2FinalizeSuccess(long taskId, JsonNode result) {
        return jdbcTemplate.query(
                        B2_FINALIZE_TASK_SUCCESS_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("result", writeJson(result)),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> transitionToRetrying(long taskId, String leaseOwner, long backoffMs, String lastError) {
        return jdbcTemplate.query(
                        TRANSITION_TASK_TO_RETRYING_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("lease_owner", leaseOwner)
                                .addValue("backoff_ms", backoffMs)
                                .addValue("last_error", lastError),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> b2TransitionToRetrying(long taskId, long backoffMs, String lastError) {
        return jdbcTemplate.query(
                        B2_TRANSITION_TASK_TO_RETRYING_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("backoff_ms", backoffMs)
                                .addValue("last_error", lastError),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> transitionToDead(long taskId, String leaseOwner, DeadReason deadReason, String lastError) {
        return jdbcTemplate.query(
                        TRANSITION_TASK_TO_DEAD_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("lease_owner", leaseOwner)
                                .addValue("dead_reason", deadReason.name())
                                .addValue("last_error", lastError),
                        rowMapper)
                .stream()
                .findFirst();
    }

    @Transactional
    public Optional<WorkerTaskRecord> b2TransitionToDead(long taskId, DeadReason deadReason, String lastError) {
        return jdbcTemplate.query(
                        B2_TRANSITION_TASK_TO_DEAD_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("dead_reason", deadReason.name())
                                .addValue("last_error", lastError),
                        rowMapper)
                .stream()
                .findFirst();
    }

    private String writeJson(JsonNode value) {
        if (value == null) {
            return null;
        }

        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Failed to serialize JSON payload", exception);
        }
    }

    private static String loadSql(String resourcePath) {
        try (InputStream inputStream = new ClassPathResource(resourcePath).getInputStream()) {
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to load SQL resource: " + resourcePath, exception);
        }
    }
}
