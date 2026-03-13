package dev.ammarsalman.tasks.common.kafka;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

public final class TaskJsonSupport {

    private TaskJsonSupport() {
    }

    public static ObjectMapper newObjectMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    public static <T> JsonSerializer<T> newSerializer() {
        JsonSerializer<T> serializer = new JsonSerializer<>(newObjectMapper());
        serializer.setAddTypeInfo(false);
        return serializer;
    }

    public static <T> JsonDeserializer<T> newDeserializer(Class<T> targetType) {
        JsonDeserializer<T> deserializer = new JsonDeserializer<>(targetType, newObjectMapper(), false);
        deserializer.addTrustedPackages(KafkaConventions.TRUSTED_MESSAGE_PACKAGE);
        deserializer.ignoreTypeHeaders();
        return deserializer;
    }
}
