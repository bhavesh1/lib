package com.cache.distributed;

import com.cache.CacheConfig;
import com.cache.local.LocalCache;
import com.cache.serialization.CacheSerializer;
import io.lettuce.core.RedisClient;
import io.lettuce.core.pubsub.RedisPubSubListener;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.lettuce.core.pubsub.api.sync.RedisPubSubCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;
import java.util.function.Consumer;

/**
 * Redis Pub/Sub based invalidation bus for cross-instance cache synchronization.
 *
 * @param <K> the key type
 * @param <V> the value type (for LocalCache reference)
 */
public class InvalidationBus<K, V> implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(InvalidationBus.class);

    private final RedisClient redisClient;
    private final StatefulRedisPubSubConnection<String, String> pubConnection;
    private final StatefulRedisPubSubConnection<String, String> subConnection;
    private final RedisPubSubCommands<String, String> pubCommands;
    private final String channel;
    private final String instanceId;
    private final CacheSerializer serializer;
    private final Class<K> keyType;
    private volatile Consumer<K> invalidationHandler;

    public InvalidationBus(CacheConfig config, RedisClient redisClient, Class<K> keyType) {
        this(config, redisClient, keyType, new CacheSerializer());
    }

    public InvalidationBus(CacheConfig config, RedisClient redisClient, Class<K> keyType, CacheSerializer serializer) {
        this.redisClient = redisClient;
        this.pubConnection = redisClient.connectPubSub();
        this.subConnection = redisClient.connectPubSub();
        this.pubCommands = pubConnection.sync();
        this.channel = config.getInvalidationChannel();
        this.instanceId = UUID.randomUUID().toString();
        this.serializer = serializer;
        this.keyType = keyType;

        setupSubscription();
        logger.info("Initialized InvalidationBus on channel: {}, instanceId: {}", channel, instanceId);
    }

    /**
     * Set the handler to be called when a remote invalidation is received.
     *
     * @param handler the invalidation handler
     */
    public void setInvalidationHandler(Consumer<K> handler) {
        this.invalidationHandler = handler;
    }

    /**
     * Connect the invalidation bus to a local cache.
     * When remote invalidations are received, the local cache will be invalidated.
     *
     * @param localCache the local cache to connect
     */
    public void connectToLocalCache(LocalCache<K, V> localCache) {
        setInvalidationHandler(localCache::invalidate);
    }

    private void setupSubscription() {
        subConnection.addListener(new RedisPubSubListener<>() {
            @Override
            public void message(String channel, String message) {
                handleMessage(message);
            }

            @Override
            public void message(String pattern, String channel, String message) {
                handleMessage(message);
            }

            @Override
            public void subscribed(String channel, long count) {
                logger.debug("Subscribed to channel: {}, count: {}", channel, count);
            }

            @Override
            public void psubscribed(String pattern, long count) {
            }

            @Override
            public void unsubscribed(String channel, long count) {
                logger.debug("Unsubscribed from channel: {}, count: {}", channel, count);
            }

            @Override
            public void punsubscribed(String pattern, long count) {
            }
        });

        subConnection.sync().subscribe(channel);
    }

    private void handleMessage(String message) {
        try {
            InvalidationMessage<K> msg = parseMessage(message);

            // Ignore messages from this instance
            if (instanceId.equals(msg.sourceInstanceId())) {
                logger.debug("Ignoring self-published invalidation for key: {}", msg.key());
                return;
            }

            logger.debug("Received remote invalidation for key: {} from instance: {}",
                    msg.key(), msg.sourceInstanceId());

            if (invalidationHandler != null) {
                invalidationHandler.accept(msg.key());
            }
        } catch (Exception e) {
            logger.error("Failed to process invalidation message: {}", message, e);
        }
    }

    /**
     * Publish an invalidation message for a key.
     *
     * @param key the key that was invalidated
     */
    public void publishInvalidation(K key) {
        try {
            InvalidationMessage<K> msg = new InvalidationMessage<>(instanceId, key);
            String message = serializeMessage(msg);
            pubCommands.publish(channel, message);
            logger.debug("Published invalidation for key: {}", key);
        } catch (Exception e) {
            logger.error("Failed to publish invalidation for key: {}", key, e);
        }
    }

    private String serializeMessage(InvalidationMessage<K> msg) {
        // Simple format: instanceId|serializedKey
        return msg.sourceInstanceId() + "|" + serializer.serialize(msg.key());
    }

    @SuppressWarnings("unchecked")
    private InvalidationMessage<K> parseMessage(String message) {
        int separatorIndex = message.indexOf('|');
        if (separatorIndex == -1) {
            throw new IllegalArgumentException("Invalid message format: " + message);
        }
        String sourceInstanceId = message.substring(0, separatorIndex);
        String keyJson = message.substring(separatorIndex + 1);
        K key = serializer.deserialize(keyJson, keyType);
        return new InvalidationMessage<>(sourceInstanceId, key);
    }

    /**
     * Get this instance's unique identifier.
     *
     * @return the instance ID
     */
    public String getInstanceId() {
        return instanceId;
    }

    @Override
    public void close() {
        logger.info("Closing InvalidationBus");
        try {
            subConnection.sync().unsubscribe(channel);
        } catch (Exception e) {
            logger.warn("Error unsubscribing from channel", e);
        }
        if (pubConnection != null) {
            pubConnection.close();
        }
        if (subConnection != null) {
            subConnection.close();
        }
    }

    /**
     * Internal record for invalidation messages.
     */
    private record InvalidationMessage<K>(String sourceInstanceId, K key) {
    }
}
