package com.cache.strategy;

import com.cache.distributed.DistributedCache;
import com.cache.local.LocalCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Invalidation strategy: write to L2 only, invalidate L1.
 * L2 is the source of truth, good for read-heavy workloads.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class InvalidationStrategy<K, V> implements CacheStrategy<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(InvalidationStrategy.class);

    @Override
    public void put(K key, V value, LocalCache<K, V> l1, DistributedCache<K, V> l2) {
        logger.debug("Invalidation strategy put for key: {}", key);
        // Write to L2 only
        l2.put(key, value);
        // Invalidate L1 (remove if present)
        l1.invalidate(key);
    }

    @Override
    public void invalidate(K key, LocalCache<K, V> l1, DistributedCache<K, V> l2) {
        logger.debug("Invalidation strategy invalidate for key: {}", key);
        // Invalidate both caches
        l2.invalidate(key);
        l1.invalidate(key);
    }
}
