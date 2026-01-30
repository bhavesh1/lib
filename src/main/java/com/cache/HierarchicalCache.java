package com.cache;

import com.cache.distributed.DistributedCache;
import com.cache.distributed.InvalidationBus;
import com.cache.local.LocalCache;
import com.cache.serialization.CacheSerializer;
import com.cache.strategy.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Main facade for the hierarchical cache system.
 * Manages L1 (local Caffeine) and L2 (Redis) caches with configurable consistency strategies.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class HierarchicalCache<K, V> implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(HierarchicalCache.class);

    private final LocalCache<K, V> l1Cache;
    private final DistributedCache<K, V> l2Cache;
    private final InvalidationBus<K, V> invalidationBus;
    private final Map<ConsistencyStrategy, CacheStrategy<K, V>> strategies;
    private final ReadWriteLock strategyLock;
    private volatile ConsistencyStrategy currentStrategy;

    /**
     * Create a new HierarchicalCache with the given configuration.
     *
     * @param config the cache configuration
     * @param keyType the class of the key type (for deserialization)
     * @param valueType the class of the value type (for deserialization)
     */
    public HierarchicalCache(CacheConfig config, Class<K> keyType, Class<V> valueType) {
        this(config, keyType, valueType, new CacheSerializer());
    }

    /**
     * Create a new HierarchicalCache with the given configuration and custom serializer.
     *
     * @param config the cache configuration
     * @param keyType the class of the key type (for deserialization)
     * @param valueType the class of the value type (for deserialization)
     * @param serializer the custom serializer to use
     */
    public HierarchicalCache(CacheConfig config, Class<K> keyType, Class<V> valueType, CacheSerializer serializer) {
        this.l1Cache = new LocalCache<>(config);
        this.l2Cache = new DistributedCache<>(config, valueType, serializer);
        this.invalidationBus = new InvalidationBus<>(config, l2Cache.getRedisClient(), keyType, serializer);
        this.strategies = initializeStrategies();
        this.strategyLock = new ReentrantReadWriteLock();
        this.currentStrategy = config.getConsistencyStrategy();

        // Connect invalidation bus to local cache
        invalidationBus.connectToLocalCache(l1Cache);

        logger.info("Initialized HierarchicalCache with strategy: {}", currentStrategy);
    }

    /**
     * Package-private constructor for testing with mock caches.
     */
    HierarchicalCache(LocalCache<K, V> l1Cache, DistributedCache<K, V> l2Cache,
                      InvalidationBus<K, V> invalidationBus, ConsistencyStrategy strategy) {
        this.l1Cache = l1Cache;
        this.l2Cache = l2Cache;
        this.invalidationBus = invalidationBus;
        this.strategies = initializeStrategies();
        this.strategyLock = new ReentrantReadWriteLock();
        this.currentStrategy = strategy;

        if (invalidationBus != null) {
            invalidationBus.connectToLocalCache(l1Cache);
        }
    }

    private Map<ConsistencyStrategy, CacheStrategy<K, V>> initializeStrategies() {
        Map<ConsistencyStrategy, CacheStrategy<K, V>> map = new EnumMap<>(ConsistencyStrategy.class);
        map.put(ConsistencyStrategy.WRITE_THROUGH, new WriteThroughStrategy<>());
        map.put(ConsistencyStrategy.WRITE_BEHIND, new WriteBehindStrategy<>());
        map.put(ConsistencyStrategy.INVALIDATION, new InvalidationStrategy<>());
        return map;
    }

    /**
     * Get a value from the cache.
     * Checks L1 first, falls back to L2, and populates L1 on L2 hit.
     *
     * @param key the key
     * @return Optional containing the value if found
     */
    public Optional<V> get(K key) {
        strategyLock.readLock().lock();
        try {
            CacheStrategy<K, V> strategy = strategies.get(currentStrategy);
            return strategy.get(key, l1Cache, l2Cache);
        } finally {
            strategyLock.readLock().unlock();
        }
    }

    /**
     * Put a value into the cache using the current consistency strategy.
     *
     * @param key the key
     * @param value the value
     */
    public void put(K key, V value) {
        strategyLock.readLock().lock();
        try {
            CacheStrategy<K, V> strategy = strategies.get(currentStrategy);
            strategy.put(key, value, l1Cache, l2Cache);
            // Publish invalidation to other instances
            if (invalidationBus != null) {
                invalidationBus.publishInvalidation(key);
            }
        } finally {
            strategyLock.readLock().unlock();
        }
    }

    /**
     * Invalidate (remove) a key from both caches.
     *
     * @param key the key to invalidate
     */
    public void invalidate(K key) {
        strategyLock.readLock().lock();
        try {
            CacheStrategy<K, V> strategy = strategies.get(currentStrategy);
            strategy.invalidate(key, l1Cache, l2Cache);
            // Publish invalidation to other instances
            if (invalidationBus != null) {
                invalidationBus.publishInvalidation(key);
            }
        } finally {
            strategyLock.readLock().unlock();
        }
    }

    /**
     * Invalidate all entries in the L1 cache.
     * Note: This does not affect L2 cache or other instances.
     */
    public void invalidateAllLocal() {
        l1Cache.invalidateAll();
    }

    /**
     * Get the current consistency strategy.
     *
     * @return the current strategy
     */
    public ConsistencyStrategy getConsistencyStrategy() {
        strategyLock.readLock().lock();
        try {
            return currentStrategy;
        } finally {
            strategyLock.readLock().unlock();
        }
    }

    /**
     * Change the consistency strategy at runtime.
     *
     * @param strategy the new strategy to use
     */
    public void setConsistencyStrategy(ConsistencyStrategy strategy) {
        strategyLock.writeLock().lock();
        try {
            if (this.currentStrategy != strategy) {
                logger.info("Changing consistency strategy from {} to {}", currentStrategy, strategy);
                this.currentStrategy = strategy;
            }
        } finally {
            strategyLock.writeLock().unlock();
        }
    }

    /**
     * Get the L1 (local) cache.
     *
     * @return the local cache
     */
    public LocalCache<K, V> getL1Cache() {
        return l1Cache;
    }

    /**
     * Get the L2 (distributed) cache.
     *
     * @return the distributed cache
     */
    public DistributedCache<K, V> getL2Cache() {
        return l2Cache;
    }

    /**
     * Get the invalidation bus.
     *
     * @return the invalidation bus
     */
    public InvalidationBus<K, V> getInvalidationBus() {
        return invalidationBus;
    }

    @Override
    public void close() {
        logger.info("Closing HierarchicalCache");

        // Close strategies that need cleanup
        for (CacheStrategy<K, V> strategy : strategies.values()) {
            try {
                strategy.close();
            } catch (Exception e) {
                logger.warn("Error closing strategy", e);
            }
        }

        // Close invalidation bus
        if (invalidationBus != null) {
            try {
                invalidationBus.close();
            } catch (Exception e) {
                logger.warn("Error closing invalidation bus", e);
            }
        }

        // Close L2 cache (which closes Redis connections)
        if (l2Cache != null) {
            try {
                l2Cache.close();
            } catch (Exception e) {
                logger.warn("Error closing L2 cache", e);
            }
        }
    }
}
