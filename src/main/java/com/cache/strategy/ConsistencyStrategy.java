package com.cache.strategy;

/**
 * Enum defining the available cache consistency strategies.
 */
public enum ConsistencyStrategy {
    /**
     * Synchronous write to both L1 and L2 caches.
     * Provides strong consistency at the cost of higher write latency.
     */
    WRITE_THROUGH,

    /**
     * Write to L1 immediately, write to L2 asynchronously.
     * Lower write latency but risk of data loss on crash.
     */
    WRITE_BEHIND,

    /**
     * Write to L2 only, invalidate L1.
     * L2 is the source of truth, good for read-heavy workloads.
     */
    INVALIDATION
}
