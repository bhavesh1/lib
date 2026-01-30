package com.cache;

import com.cache.strategy.ConsistencyStrategy;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for the hierarchical cache.
 * Use the builder pattern to create instances.
 */
public class CacheConfig {

    private final long l1MaxSize;
    private final Duration l1ExpireAfterWrite;
    private final Duration l2ExpireAfterWrite;
    private final String redisUri;
    private final String keyPrefix;
    private final ConsistencyStrategy consistencyStrategy;

    private CacheConfig(Builder builder) {
        this.l1MaxSize = builder.l1MaxSize;
        this.l1ExpireAfterWrite = builder.l1ExpireAfterWrite;
        this.l2ExpireAfterWrite = builder.l2ExpireAfterWrite;
        this.redisUri = builder.redisUri;
        this.keyPrefix = builder.keyPrefix;
        this.consistencyStrategy = builder.consistencyStrategy;
    }

    public static Builder builder() {
        return new Builder();
    }

    public long getL1MaxSize() {
        return l1MaxSize;
    }

    public Duration getL1ExpireAfterWrite() {
        return l1ExpireAfterWrite;
    }

    public Duration getL2ExpireAfterWrite() {
        return l2ExpireAfterWrite;
    }

    public String getRedisUri() {
        return redisUri;
    }

    public String getKeyPrefix() {
        return keyPrefix;
    }

    public ConsistencyStrategy getConsistencyStrategy() {
        return consistencyStrategy;
    }

    public String getInvalidationChannel() {
        return "cache:invalidate:" + keyPrefix;
    }

    public static class Builder {
        private long l1MaxSize = 10_000;
        private Duration l1ExpireAfterWrite = Duration.ofMinutes(5);
        private Duration l2ExpireAfterWrite = Duration.ofHours(1);
        private String redisUri = "redis://localhost:6379";
        private String keyPrefix = "cache:";
        private ConsistencyStrategy consistencyStrategy = ConsistencyStrategy.WRITE_THROUGH;

        private Builder() {}

        public Builder l1MaxSize(long l1MaxSize) {
            if (l1MaxSize <= 0) {
                throw new IllegalArgumentException("L1 max size must be positive");
            }
            this.l1MaxSize = l1MaxSize;
            return this;
        }

        public Builder l1ExpireAfterWrite(Duration l1ExpireAfterWrite) {
            this.l1ExpireAfterWrite = Objects.requireNonNull(l1ExpireAfterWrite, "L1 expire duration cannot be null");
            return this;
        }

        public Builder l2ExpireAfterWrite(Duration l2ExpireAfterWrite) {
            this.l2ExpireAfterWrite = Objects.requireNonNull(l2ExpireAfterWrite, "L2 expire duration cannot be null");
            return this;
        }

        public Builder redisUri(String redisUri) {
            this.redisUri = Objects.requireNonNull(redisUri, "Redis URI cannot be null");
            return this;
        }

        public Builder keyPrefix(String keyPrefix) {
            this.keyPrefix = Objects.requireNonNull(keyPrefix, "Key prefix cannot be null");
            return this;
        }

        public Builder consistencyStrategy(ConsistencyStrategy consistencyStrategy) {
            this.consistencyStrategy = Objects.requireNonNull(consistencyStrategy, "Consistency strategy cannot be null");
            return this;
        }

        public CacheConfig build() {
            return new CacheConfig(this);
        }
    }
}
