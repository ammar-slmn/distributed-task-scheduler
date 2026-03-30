package dev.ammarsalman.tasks.infra;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class DatabaseSchemaIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("tasks")
            .withUsername("tasks")
            .withPassword("tasks");

    private static Flyway flyway;

    @BeforeAll
    static void setUp() {
        flyway = Flyway.configure()
                .dataSource(
                        postgres.getJdbcUrl(),
                        postgres.getUsername(),
                        postgres.getPassword()
                )
                .locations("filesystem:db/migrations")
                .load();
        flyway.migrate();
    }

    @Test
    void tasksTableExists() throws SQLException {
        try (Connection conn = postgres.createConnection("")) {
            DatabaseMetaData meta = conn.getMetaData();
            ResultSet tables = meta.getTables(null, null, "tasks", null);
            assertTrue(tables.next(), "tasks table should exist");
            assertEquals("tasks", tables.getString("TABLE_NAME"));
        }
    }

    @Test
    void tasksTableHasRequiredColumns() throws SQLException {
        try (Connection conn = postgres.createConnection("")) {
            DatabaseMetaData meta = conn.getMetaData();
            ResultSet columns = meta.getColumns(null, null, "tasks", null);
            
            Set<String> requiredColumns = Set.of(
                    "id", "status", "task_type", "payload", "result",
                    "attempts", "max_retries", "requested_scheduled_time", "scheduled_time", "dispatched_at",
                    "lease_owner", "lease_expires_at", "heartbeat_at",
                    "last_error", "dead_reason", "idempotency_key", "correlation_id",
                    "created_at", "updated_at", "started_at", "finished_at"
            );
            
            Set<String> foundColumns = new HashSet<>();
            while (columns.next()) {
                foundColumns.add(columns.getString("COLUMN_NAME").toLowerCase());
            }
            
            for (String required : requiredColumns) {
                assertTrue(foundColumns.contains(required), 
                        "Column " + required + " should exist in tasks table");
            }
        }
    }

    @Test
    void idempotencyKeyIsUnique() throws SQLException {
        try (Connection conn = postgres.createConnection("")) {
            DatabaseMetaData meta = conn.getMetaData();
            ResultSet indexes = meta.getIndexInfo(null, null, "tasks", true, false);
            
            boolean foundUnique = false;
            while (indexes.next()) {
                String columnName = indexes.getString("COLUMN_NAME");
                boolean unique = indexes.getBoolean("NON_UNIQUE");
                if ("idempotency_key".equalsIgnoreCase(columnName) && !unique) {
                    foundUnique = true;
                    break;
                }
            }
            assertTrue(foundUnique, "idempotency_key should have a unique constraint");
        }
    }

    @Test
    void updatedAtChangesOnUpdate() throws SQLException, InterruptedException {
        try (Connection conn = postgres.createConnection("")) {
            
            conn.createStatement().execute(
                    "INSERT INTO tasks (task_type, status, scheduled_time) " +
                    "VALUES ('test-task-update', 'QUEUED', NOW())"
            );
            
            ResultSet selectBefore = conn.createStatement().executeQuery(
                    "SELECT updated_at FROM tasks WHERE task_type = 'test-task-update' ORDER BY id DESC LIMIT 1"
            );
            assertTrue(selectBefore.next());
            Timestamp beforeUpdate = selectBefore.getTimestamp("updated_at");
            
            Thread.sleep(100);
            
            conn.createStatement().execute(
                    "UPDATE tasks SET status = 'RUNNING' WHERE task_type = 'test-task-update'"
            );
            
            ResultSet selectAfter = conn.createStatement().executeQuery(
                    "SELECT updated_at FROM tasks WHERE task_type = 'test-task-update' ORDER BY id DESC LIMIT 1"
            );
            assertTrue(selectAfter.next());
            Timestamp afterUpdate = selectAfter.getTimestamp("updated_at");
            
            assertTrue(afterUpdate.after(beforeUpdate), 
                    "updated_at should change after update");
        }
    }

    @Test
    void updatedAtTriggerUsesClockTimestampAfterAllMigrations() throws SQLException {
        try (Connection conn = postgres.createConnection("")) {
            ResultSet functionDefinition = conn.createStatement().executeQuery(
                    "SELECT pg_get_functiondef('update_updated_at_column'::regproc) AS definition");

            assertTrue(functionDefinition.next());
            assertTrue(functionDefinition.getString("definition").contains("clock_timestamp()"),
                    "updated_at trigger should use clock_timestamp() after all migrations");
        }
    }

    @Test
    void requiredIndexesExist() throws SQLException {
        try (Connection conn = postgres.createConnection("")) {
            DatabaseMetaData meta = conn.getMetaData();
            
            Map<String, String[]> expectedIndexes = Map.of(
                    "idx_tasks_status_scheduled", new String[]{"status", "scheduled_time"},
                    "idx_tasks_status_lease_expires", new String[]{"status", "lease_expires_at"},
                    "idx_tasks_status_dispatched", new String[]{"status", "dispatched_at"},
                    "idx_tasks_status_attempts", new String[]{"status", "attempts"}
            );
            
            ResultSet indexes = meta.getIndexInfo(null, null, "tasks", false, false);
            Set<String> foundIndexes = new HashSet<>();
            while (indexes.next()) {
                String indexName = indexes.getString("INDEX_NAME");
                if (indexName != null) {
                    foundIndexes.add(indexName.toLowerCase());
                }
            }
            
            for (String expectedIndex : expectedIndexes.keySet()) {
                assertTrue(foundIndexes.contains(expectedIndex.toLowerCase()),
                        "Index " + expectedIndex + " should exist");
            }
        }
    }
}
