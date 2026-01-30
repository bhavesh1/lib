package com.cache.distributed;

import com.cache.CacheConfig;
import com.cache.exception.CacheException;
import com.cache.serialization.CacheSerializer;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;

/**
 * L2 cache implementation wrapping Redis via Lettuce.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class DistributedCache<K, V> implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(DistributedCache.class);

    private final RedisClient redisClient;
    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> commands;
    private final CacheSerializer serializer;
    private final String keyPrefix;
    private final Duration ttl;
    private final Class<V> valueType;

    public DistributedCache(CacheConfig config, Class<V> valueType) {
        this(config, valueType, new CacheSerializer());
    }

    public DistributedCache(CacheConfig config, Class<V> valueType, CacheSerializer serializer) {
        this.redisClient = RedisClient.create(config.getRedisUri());
        this.connection = redisClient.connect();
        this.commands = connection.sync();
        this.serializer = serializer;
        this.keyPrefix = config.getKeyPrefix();
        this.ttl = config.getL2ExpireAfterWrite();
        this.valueType = valueType;
        logger.info("Initialized L2 cache with Redis URI={}, keyPrefix={}, ttl={}",
                config.getRedisUri(), keyPrefix, ttl);
    }

    /**
     * Get the Redis client for pub/sub operations.
     *
     * @return the Redis client
     */
    public RedisClient getRedisClient() {
        return redisClient;
    }

    /**
     * Get a value from Redis.
     *
     * @param key the key
     * @return Optional containing the value if present
     */
    public Optional<V> get(K key) {
        try {
            String redisKey = buildKey(key);
            String json = commands.get(redisKey);
            if (json != null) {
                logger.debug("L2 cache hit for key: {}", key);
                V value = serializer.deserialize(json, valueType);
                return Optional.ofNullable(value);
            }
            logger.debug("L2 cache miss for key: {}", key);
            return Optional.empty();
        } catch (Exception e) {
            throw new CacheException("Failed to get from L2 cache: " + key, e);
        }
    }

    /**
     * Put a value into Redis with TTL.
     *
     * @param key the key
     * @param value the value
     */
    public void put(K key, V value) {
        try {
            String redisKey = buildKey(key);
            String json = serializer.serialize(value);
            commands.setex(redisKey, ttl.toSeconds(), json);
            logger.debug("L2 cache put for key: {} with TTL: {}s", key, ttl.toSeconds());
        } catch (Exception e) {
            throw new CacheException("Failed to put to L2 cache: " + key, e);
        }
    }

    /**
     * Put a value into Redis asynchronously with TTL.
     *
     * @param key the key
     * @param value the value
     */
    public void putAsync(K key, V value) {
        try {
            String redisKey = buildKey(key);
            String json = serializer.serialize(value);
            connection.async().setex(redisKey, ttl.toSeconds(), json)
                    .thenAccept(result -> logger.debug("L2 async cache put completed for key: {}", key))
                    .exceptionally(ex -> {
                        logger.error("L2 async cache put failed for key: {}", key, ex);
                        return null;
                    });
        } catch (Exception e) {
            throw new CacheException("Failed to queue async put to L2 cache: " + key, e);
        }
    }

    /**
     * Invalidate (remove) a key from Redis.
     *
     * @param key the key to invalidate
     */
    public void invalidate(K key) {
        try {
            String redisKey = buildKey(key);
            commands.del(redisKey);
            logger.debug("L2 cache invalidated key: {}", key);
        } catch (Exception e) {
            throw new CacheException("Failed to invalidate from L2 cache: " + key, e);
        }
    }

    /**
     * Check if a key exists in Redis.
     *
     * @param key the key
     * @return true if the key exists
     */
    public boolean exists(K key) {
        try {
            String redisKey = buildKey(key);
            return commands.exists(redisKey) > 0;
        } catch (Exception e) {
            throw new CacheException("Failed to check existence in L2 cache: " + key, e);
        }
    }

    private String buildKey(K key) {
        return keyPrefix + key.toString();
    }

    @Override
    public void close() {
        logger.info("Closing L2 cache connection");
        if (connection != null) {
            connection.close();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }
}
