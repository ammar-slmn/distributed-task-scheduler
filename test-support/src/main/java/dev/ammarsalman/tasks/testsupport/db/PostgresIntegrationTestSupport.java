package dev.ammarsalman.tasks.testsupport.db;

import java.nio.file.Files;
import java.nio.file.Path;
import org.flywaydb.core.Flyway;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.PostgreSQLContainer;

public final class PostgresIntegrationTestSupport {

    public static final String POSTGRES_IMAGE = "postgres:16-alpine";

    private static final Path MIGRATIONS_PATH = resolveMigrationsPath();

    private PostgresIntegrationTestSupport() {
    }

    public static void registerDatasourceAndDbEnv(DynamicPropertyRegistry registry, PostgreSQLContainer<?> postgres) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", postgres::getDriverClassName);
        registry.add("DB_HOST", postgres::getHost);
        registry.add("DB_PORT", () -> Integer.toString(postgres.getMappedPort(5432)));
        registry.add("DB_NAME", postgres::getDatabaseName);
        registry.add("DB_USER", postgres::getUsername);
        registry.add("DB_PASSWORD", postgres::getPassword);
    }

    public static PostgreSQLContainer<?> newPostgresContainer() {
        return new PostgreSQLContainer<>(POSTGRES_IMAGE);
    }

    public static void migrateSchema(PostgreSQLContainer<?> postgres) {
        Flyway.configure()
                .dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .locations("filesystem:" + MIGRATIONS_PATH)
                .load()
                .migrate();
    }

    private static Path resolveMigrationsPath() {
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            Path candidate = current.resolve("infra").resolve("db").resolve("migrations");
            if (Files.isDirectory(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }

        throw new IllegalStateException("Could not locate infra/db/migrations from the current module path");
    }
}
