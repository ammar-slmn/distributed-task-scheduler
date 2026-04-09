package dev.ammarsalman.tasks.scheduler.repository;

import dev.ammarsalman.tasks.common.DeadReason;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class ReaperRecoveryRepository {

    private static final String FIND_EXPIRED_LEASE_RETRY_CANDIDATES_SQL = loadSql("db/queries/scheduler/task_find_expired_lease_retry_candidates.sql");
    private static final String RECOVER_EXPIRED_LEASE_TO_RETRYING_SQL = loadSql("db/queries/scheduler/task_recover_expired_lease_to_retrying.sql");
    private static final String FIND_EXPIRED_LEASE_DEAD_CANDIDATES_SQL = loadSql("db/queries/scheduler/task_find_expired_lease_dead_candidates.sql");
    private static final String RECOVER_EXPIRED_LEASE_TO_DEAD_SQL = loadSql("db/queries/scheduler/task_recover_expired_lease_to_dead.sql");
    private static final String FIND_PENDING_EXPIRED_LEASE_DEAD_SIDE_EFFECTS_SQL = loadSql("db/queries/scheduler/task_find_pending_expired_lease_dead_side_effects.sql");
    private static final String FIND_STALE_DISPATCH_CANDIDATES_SQL = loadSql("db/queries/scheduler/task_find_stale_dispatch_candidates.sql");
    private static final String REFRESH_STALE_DISPATCH_SQL = loadSql("db/queries/scheduler/task_refresh_stale_dispatch.sql");
    private static final String FIND_ORPHAN_EXHAUSTED_CANDIDATES_SQL = loadSql("db/queries/scheduler/task_find_orphan_exhausted_candidates.sql");
    private static final String RECOVER_ORPHAN_EXHAUSTED_TO_DEAD_SQL = loadSql("db/queries/scheduler/task_recover_orphan_exhausted_to_dead.sql");
    private static final String FIND_PENDING_ORPHAN_EXHAUSTED_DEAD_SIDE_EFFECTS_SQL = loadSql("db/queries/scheduler/task_find_pending_orphan_exhausted_dead_side_effects.sql");
    private static final String CLEAR_DEAD_SIDE_EFFECTS_PENDING_SQL = loadSql("db/queries/scheduler/task_clear_dead_side_effects_pending.sql");

    private final NamedParameterJdbcTemplate jdbcTemplate;
    private final ReaperRecoverableTaskRowMapper rowMapper = new ReaperRecoverableTaskRowMapper();
    private final StaleDispatchRecoverableTaskRowMapper staleDispatchRowMapper = new StaleDispatchRecoverableTaskRowMapper();

    public ReaperRecoveryRepository(NamedParameterJdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public List<ReaperRecoverableTaskRecord> findExpiredLeaseRetryCandidates(int batchSize) {
        return jdbcTemplate.query(
                FIND_EXPIRED_LEASE_RETRY_CANDIDATES_SQL,
                new MapSqlParameterSource("batch_size", batchSize),
                rowMapper);
    }

    @Transactional
    public java.util.Optional<ReaperRecoverableTaskRecord> recoverExpiredLeaseToRetrying(long taskId, long backoffMs, String lastError) {
        return jdbcTemplate.query(
                        RECOVER_EXPIRED_LEASE_TO_RETRYING_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("backoff_ms", backoffMs)
                                .addValue("last_error", lastError),
                        rowMapper)
                .stream()
                .findFirst();
    }

    public List<ReaperRecoverableTaskRecord> findExpiredLeaseDeadCandidates(int batchSize) {
        return jdbcTemplate.query(
                FIND_EXPIRED_LEASE_DEAD_CANDIDATES_SQL,
                new MapSqlParameterSource("batch_size", batchSize),
                rowMapper);
    }

    @Transactional
    public java.util.Optional<ReaperRecoverableTaskRecord> recoverExpiredLeaseToDead(long taskId, String lastError) {
        return jdbcTemplate.query(
                        RECOVER_EXPIRED_LEASE_TO_DEAD_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("last_error", lastError),
                        rowMapper)
                .stream()
                .findFirst();
    }

    public List<ReaperRecoverableTaskRecord> findPendingExpiredLeaseDeadSideEffects(int batchSize) {
        return jdbcTemplate.query(
                FIND_PENDING_EXPIRED_LEASE_DEAD_SIDE_EFFECTS_SQL,
                new MapSqlParameterSource("batch_size", batchSize),
                rowMapper);
    }

    public List<StaleDispatchRecoverableTaskRecord> findStaleDispatchCandidates(int batchSize, java.time.Instant cutoff) {
        return jdbcTemplate.query(
                FIND_STALE_DISPATCH_CANDIDATES_SQL,
                new MapSqlParameterSource()
                        .addValue("batch_size", batchSize)
                        .addValue("cutoff", java.sql.Timestamp.from(cutoff)),
                staleDispatchRowMapper);
    }

    @Transactional
    public java.util.Optional<StaleDispatchRecoverableTaskRecord> refreshStaleDispatch(long taskId, java.time.Instant cutoff) {
        return jdbcTemplate.query(
                        REFRESH_STALE_DISPATCH_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("cutoff", java.sql.Timestamp.from(cutoff)),
                        staleDispatchRowMapper)
                .stream()
                .findFirst();
    }

    public List<ReaperRecoverableTaskRecord> findOrphanExhaustedCandidates(int batchSize) {
        return jdbcTemplate.query(
                FIND_ORPHAN_EXHAUSTED_CANDIDATES_SQL,
                new MapSqlParameterSource("batch_size", batchSize),
                rowMapper);
    }

    @Transactional
    public java.util.Optional<ReaperRecoverableTaskRecord> recoverOrphanExhaustedToDead(long taskId, String lastError) {
        return jdbcTemplate.query(
                        RECOVER_ORPHAN_EXHAUSTED_TO_DEAD_SQL,
                        new MapSqlParameterSource()
                                .addValue("id", taskId)
                                .addValue("last_error", lastError),
                        rowMapper)
                .stream()
                .findFirst();
    }

    public List<ReaperRecoverableTaskRecord> findPendingOrphanExhaustedDeadSideEffects(int batchSize) {
        return jdbcTemplate.query(
                FIND_PENDING_ORPHAN_EXHAUSTED_DEAD_SIDE_EFFECTS_SQL,
                new MapSqlParameterSource("batch_size", batchSize),
                rowMapper);
    }

    @Transactional
    public boolean clearPendingDeadSideEffects(long taskId, DeadReason deadReason) {
        return jdbcTemplate.update(
                CLEAR_DEAD_SIDE_EFFECTS_PENDING_SQL,
                new MapSqlParameterSource()
                        .addValue("id", taskId)
                        .addValue("dead_reason", deadReason.name())) == 1;
    }

    private static String loadSql(String resourcePath) {
        try (InputStream inputStream = new ClassPathResource(resourcePath).getInputStream()) {
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to load SQL resource: " + resourcePath, exception);
        }
    }
}
