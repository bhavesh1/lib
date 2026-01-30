package com.cache.strategy;

import com.cache.distributed.DistributedCache;
import com.cache.local.LocalCache;

import java.util.Optional;

/**
 * Interface for cache consistency strategy implementations.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public interface CacheStrategy<K, V> {

    /**
     * Put a value into the cache using this strategy.
     *
     * @param key the key
     * @param value the value
     * @param l1 the local (L1) cache
     * @param l2 the distributed (L2) cache
     */
    void put(K key, V value, LocalCache<K, V> l1, DistributedCache<K, V> l2);

    /**
     * Get a value from the cache using this strategy.
     * Default implementation: check L1 first, then L2, populate L1 on L2 hit.
     *
     * @param key the key
     * @param l1 the local (L1) cache
     * @param l2 the distributed (L2) cache
     * @return Optional containing the value if found
     */
    default Optional<V> get(K key, LocalCache<K, V> l1, DistributedCache<K, V> l2) {
        // Check L1 first
        Optional<V> l1Value = l1.get(key);
        if (l1Value.isPresent()) {
            return l1Value;
        }

        // Check L2, populate L1 on hit
        Optional<V> l2Value = l2.get(key);
        if (l2Value.isPresent()) {
            l1.put(key, l2Value.get());
            return l2Value;
        }

        return Optional.empty();
    }

    /**
     * Invalidate a key from the cache using this strategy.
     *
     * @param key the key to invalidate
     * @param l1 the local (L1) cache
     * @param l2 the distributed (L2) cache
     */
    void invalidate(K key, LocalCache<K, V> l1, DistributedCache<K, V> l2);

    /**
     * Called when the cache is being closed. Override for cleanup.
     */
    default void close() {
        // Default: no-op
    }
}
