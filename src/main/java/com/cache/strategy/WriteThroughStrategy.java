package com.cache.strategy;

import com.cache.distributed.DistributedCache;
import com.cache.local.LocalCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Write-through strategy: synchronously write to both L1 and L2 caches.
 * Provides strong consistency at the cost of higher write latency.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class WriteThroughStrategy<K, V> implements CacheStrategy<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(WriteThroughStrategy.class);

    @Override
    public void put(K key, V value, LocalCache<K, V> l1, DistributedCache<K, V> l2) {
        logger.debug("Write-through put for key: {}", key);
        // Write to L2 first (sync)
        l2.put(key, value);
        // Write to L1
        l1.put(key, value);
    }

    @Override
    public void invalidate(K key, LocalCache<K, V> l1, DistributedCache<K, V> l2) {
        logger.debug("Write-through invalidate for key: {}", key);
        // Invalidate both caches
        l2.invalidate(key);
        l1.invalidate(key);
    }
}
