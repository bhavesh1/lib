package com.cache.local;

import com.cache.CacheConfig;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

/**
 * L1 cache implementation wrapping Caffeine.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class LocalCache<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(LocalCache.class);

    private final Cache<K, V> cache;

    public LocalCache(CacheConfig config) {
        this.cache = Caffeine.newBuilder()
                .maximumSize(config.getL1MaxSize())
                .expireAfterWrite(config.getL1ExpireAfterWrite())
                .recordStats()
                .build();
        logger.info("Initialized L1 cache with maxSize={}, expireAfterWrite={}",
                config.getL1MaxSize(), config.getL1ExpireAfterWrite());
    }

    /**
     * Get a value from the local cache.
     *
     * @param key the key
     * @return Optional containing the value if present
     */
    public Optional<V> get(K key) {
        V value = cache.getIfPresent(key);
        if (value != null) {
            logger.debug("L1 cache hit for key: {}", key);
        } else {
            logger.debug("L1 cache miss for key: {}", key);
        }
        return Optional.ofNullable(value);
    }

    /**
     * Put a value into the local cache.
     *
     * @param key the key
     * @param value the value
     */
    public void put(K key, V value) {
        cache.put(key, value);
        logger.debug("L1 cache put for key: {}", key);
    }

    /**
     * Invalidate (remove) a key from the local cache.
     *
     * @param key the key to invalidate
     */
    public void invalidate(K key) {
        cache.invalidate(key);
        logger.debug("L1 cache invalidated key: {}", key);
    }

    /**
     * Invalidate all entries in the local cache.
     */
    public void invalidateAll() {
        cache.invalidateAll();
        logger.info("L1 cache invalidated all entries");
    }

    /**
     * Get the approximate size of the cache.
     *
     * @return the number of entries
     */
    public long size() {
        return cache.estimatedSize();
    }

    /**
     * Get cache statistics.
     *
     * @return cache stats
     */
    public com.github.benmanes.caffeine.cache.stats.CacheStats stats() {
        return cache.stats();
    }
}
