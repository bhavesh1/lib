package com.cache.strategy;

import com.cache.distributed.DistributedCache;
import com.cache.local.LocalCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Write-behind strategy: write to L1 immediately, write to L2 asynchronously.
 * Provides lower write latency but with risk of data loss on crash.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class WriteBehindStrategy<K, V> implements CacheStrategy<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(WriteBehindStrategy.class);

    private final ExecutorService writeExecutor;

    public WriteBehindStrategy() {
        this.writeExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "cache-write-behind");
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void put(K key, V value, LocalCache<K, V> l1, DistributedCache<K, V> l2) {
        logger.debug("Write-behind put for key: {}", key);
        // Write to L1 immediately
        l1.put(key, value);
        // Queue async write to L2
        writeExecutor.submit(() -> {
            try {
                l2.put(key, value);
                logger.debug("Write-behind async L2 put completed for key: {}", key);
            } catch (Exception e) {
                logger.error("Write-behind async L2 put failed for key: {}", key, e);
            }
        });
    }

    @Override
    public void invalidate(K key, LocalCache<K, V> l1, DistributedCache<K, V> l2) {
        logger.debug("Write-behind invalidate for key: {}", key);
        // Invalidate L1 immediately
        l1.invalidate(key);
        // Queue async invalidate to L2
        writeExecutor.submit(() -> {
            try {
                l2.invalidate(key);
                logger.debug("Write-behind async L2 invalidate completed for key: {}", key);
            } catch (Exception e) {
                logger.error("Write-behind async L2 invalidate failed for key: {}", key, e);
            }
        });
    }

    @Override
    public void close() {
        logger.info("Shutting down write-behind executor");
        writeExecutor.shutdown();
        try {
            if (!writeExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                writeExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            writeExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
