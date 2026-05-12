package dev.ammarsalman.tasks.common.sql;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.springframework.core.io.ClassPathResource;

public final class SqlResourceLoader {

    private SqlResourceLoader() {
    }

    public static String load(String resourcePath) {
        try (InputStream inputStream = new ClassPathResource(resourcePath).getInputStream()) {
            return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to load SQL resource: " + resourcePath, exception);
        }
    }
}
