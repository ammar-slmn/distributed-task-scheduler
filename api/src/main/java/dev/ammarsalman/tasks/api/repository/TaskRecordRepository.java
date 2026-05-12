package dev.ammarsalman.tasks.api.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.sql.SqlResourceLoader;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class TaskRecordRepository {

    private static final String INSERT_TASK_SQL = SqlResourceLoader.load("db/queries/api/task_insert.sql");
    private static final String FIND_TASK_BY_ID_SQL = SqlResourceLoader.load("db/queries/api/task_lookup_by_id.sql");
    private static final String FIND_TASK_BY_IDEMPOTENCY_KEY_SQL = SqlResourceLoader.load("db/queries/api/task_lookup_by_idempotency_key.sql");
    private static final String IS_TASK_DUE_NOW_SQL = SqlResourceLoader.load("db/queries/api/task_is_due_now.sql");
    private static final String MARK_DISPATCHED_SQL = SqlResourceLoader.load("db/queries/api/task_mark_dispatched.sql");
    private static final String CANCEL_TASK_SQL = SqlResourceLoader.load("db/queries/api/task_cancel.sql");

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final TaskRecordRowMapper taskRecordRowMapper;

    public TaskRecordRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = TaskJsonSupport.newObjectMapper();
        this.taskRecordRowMapper = new TaskRecordRowMapper(objectMapper);
    }

    @Transactional
    public StoredTaskRecord insert(NewTaskRecord newTask) {
        MapSqlParameterSource parameters = new MapSqlParameterSource()
                .addValue("task_type", newTask.taskType())
                .addValue("payload", writeJson(newTask.payload()))
                .addValue("max_retries", newTask.maxRetries())
                .addValue("requested_scheduled_time", toOffsetDateTime(newTask.requestedScheduledTime()))
                .addValue("idempotency_key", newTask.idempotencyKey())
                .addValue("correlation_id", newTask.correlationId());

        return jdbcTemplate.query(INSERT_TASK_SQL, parameters, taskRecordRowMapper).stream()
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Insert did not return a persisted task row"));
    }

    public Optional<StoredTaskRecord> findById(long taskId) {
        return jdbcTemplate.query(
                        FIND_TASK_BY_ID_SQL,
                        new MapSqlParameterSource("id", taskId),
                        taskRecordRowMapper)
                .stream()
                .findFirst();
    }

    public Optional<StoredTaskRecord> findByIdempotencyKey(String idempotencyKey) {
        return jdbcTemplate.query(
                        FIND_TASK_BY_IDEMPOTENCY_KEY_SQL,
                        new MapSqlParameterSource("idempotency_key", idempotencyKey),
                        taskRecordRowMapper)
                .stream()
                .findFirst();
    }

    public boolean isDueNow(long taskId) {
        Boolean dueNow = jdbcTemplate.queryForObject(
                IS_TASK_DUE_NOW_SQL,
                new MapSqlParameterSource("id", taskId),
                Boolean.class);
        return Boolean.TRUE.equals(dueNow);
    }

    @Transactional
    public Optional<StoredTaskRecord> markDispatched(long taskId) {
        MapSqlParameterSource parameters = new MapSqlParameterSource()
                .addValue("id", taskId);

        return jdbcTemplate.query(MARK_DISPATCHED_SQL, parameters, taskRecordRowMapper).stream()
                .findFirst();
    }

    @Transactional
    public Optional<TaskCancelDecision> cancel(long taskId) {
        MapSqlParameterSource parameters = new MapSqlParameterSource()
                .addValue("id", taskId);

        return jdbcTemplate.query(CANCEL_TASK_SQL, parameters, (resultSet, rowNum) -> new TaskCancelDecision(
                        TaskCancelOutcome.valueOf(resultSet.getString("cancel_outcome")),
                        taskRecordRowMapper.mapRow(resultSet, rowNum)))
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

    private OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }
}
