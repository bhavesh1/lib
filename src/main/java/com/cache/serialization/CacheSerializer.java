package com.cache.serialization;

import com.cache.exception.CacheException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * JSON serializer for cache values using Jackson.
 */
public class CacheSerializer {

    private final ObjectMapper objectMapper;

    public CacheSerializer() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        this.objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    public CacheSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Serialize an object to JSON string.
     *
     * @param value the object to serialize
     * @param <V> the type of the value
     * @return JSON string representation
     * @throws CacheException if serialization fails
     */
    public <V> String serialize(V value) {
        if (value == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new CacheException("Failed to serialize value: " + value, e);
        }
    }

    /**
     * Deserialize a JSON string to an object.
     *
     * @param json the JSON string
     * @param valueType the class of the value type
     * @param <V> the type of the value
     * @return the deserialized object
     * @throws CacheException if deserialization fails
     */
    public <V> V deserialize(String json, Class<V> valueType) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        try {
            return objectMapper.readValue(json, valueType);
        } catch (JsonProcessingException e) {
            throw new CacheException("Failed to deserialize value: " + json, e);
        }
    }

    /**
     * Get the underlying ObjectMapper for custom configuration.
     *
     * @return the ObjectMapper instance
     */
    public ObjectMapper getObjectMapper() {
        return objectMapper;
    }
}
