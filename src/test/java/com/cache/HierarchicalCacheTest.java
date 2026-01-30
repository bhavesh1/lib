package com.cache;

import com.cache.distributed.DistributedCache;
import com.cache.distributed.InvalidationBus;
import com.cache.local.LocalCache;
import com.cache.strategy.ConsistencyStrategy;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class HierarchicalCacheTest {

    @Mock
    private LocalCache<String, String> l1Cache;

    @Mock
    private DistributedCache<String, String> l2Cache;

    @Mock
    private InvalidationBus<String, String> invalidationBus;

    private HierarchicalCache<String, String> cache;

    @BeforeEach
    void setUp() {
        cache = new HierarchicalCache<>(l1Cache, l2Cache, invalidationBus, ConsistencyStrategy.WRITE_THROUGH);
    }

    @Nested
    @DisplayName("Get operations")
    class GetOperations {

        @Test
        @DisplayName("should return value from L1 cache when present")
        void shouldReturnFromL1WhenPresent() {
            when(l1Cache.get("key1")).thenReturn(Optional.of("value1"));

            Optional<String> result = cache.get("key1");

            assertTrue(result.isPresent());
            assertEquals("value1", result.get());
            verify(l1Cache).get("key1");
            verifyNoInteractions(l2Cache);
        }

        @Test
        @DisplayName("should fall back to L2 cache when L1 misses")
        void shouldFallbackToL2OnL1Miss() {
            when(l1Cache.get("key1")).thenReturn(Optional.empty());
            when(l2Cache.get("key1")).thenReturn(Optional.of("value1"));

            Optional<String> result = cache.get("key1");

            assertTrue(result.isPresent());
            assertEquals("value1", result.get());
            verify(l1Cache).get("key1");
            verify(l2Cache).get("key1");
            verify(l1Cache).put("key1", "value1"); // L1 should be populated
        }

        @Test
        @DisplayName("should return empty when both caches miss")
        void shouldReturnEmptyWhenBothMiss() {
            when(l1Cache.get("key1")).thenReturn(Optional.empty());
            when(l2Cache.get("key1")).thenReturn(Optional.empty());

            Optional<String> result = cache.get("key1");

            assertFalse(result.isPresent());
            verify(l1Cache).get("key1");
            verify(l2Cache).get("key1");
        }
    }

    @Nested
    @DisplayName("Put operations with WRITE_THROUGH strategy")
    class WriteThroughPutOperations {

        @Test
        @DisplayName("should write to both L1 and L2 caches")
        void shouldWriteToBothCaches() {
            cache.put("key1", "value1");

            verify(l2Cache).put("key1", "value1");
            verify(l1Cache).put("key1", "value1");
            verify(invalidationBus).publishInvalidation("key1");
        }
    }

    @Nested
    @DisplayName("Put operations with WRITE_BEHIND strategy")
    class WriteBehindPutOperations {

        @BeforeEach
        void setUp() {
            cache.setConsistencyStrategy(ConsistencyStrategy.WRITE_BEHIND);
        }

        @Test
        @DisplayName("should write to L1 immediately")
        void shouldWriteToL1Immediately() {
            cache.put("key1", "value1");

            verify(l1Cache).put("key1", "value1");
            verify(invalidationBus).publishInvalidation("key1");
        }
    }

    @Nested
    @DisplayName("Put operations with INVALIDATION strategy")
    class InvalidationPutOperations {

        @BeforeEach
        void setUp() {
            cache.setConsistencyStrategy(ConsistencyStrategy.INVALIDATION);
        }

        @Test
        @DisplayName("should write to L2 and invalidate L1")
        void shouldWriteToL2AndInvalidateL1() {
            cache.put("key1", "value1");

            verify(l2Cache).put("key1", "value1");
            verify(l1Cache).invalidate("key1");
            verify(invalidationBus).publishInvalidation("key1");
        }
    }

    @Nested
    @DisplayName("Invalidate operations")
    class InvalidateOperations {

        @Test
        @DisplayName("should invalidate both caches and publish")
        void shouldInvalidateBothCachesAndPublish() {
            cache.invalidate("key1");

            verify(l1Cache).invalidate("key1");
            verify(l2Cache).invalidate("key1");
            verify(invalidationBus).publishInvalidation("key1");
        }
    }

    @Nested
    @DisplayName("Strategy switching")
    class StrategySwitching {

        @Test
        @DisplayName("should change strategy at runtime")
        void shouldChangeStrategyAtRuntime() {
            assertEquals(ConsistencyStrategy.WRITE_THROUGH, cache.getConsistencyStrategy());

            cache.setConsistencyStrategy(ConsistencyStrategy.WRITE_BEHIND);
            assertEquals(ConsistencyStrategy.WRITE_BEHIND, cache.getConsistencyStrategy());

            cache.setConsistencyStrategy(ConsistencyStrategy.INVALIDATION);
            assertEquals(ConsistencyStrategy.INVALIDATION, cache.getConsistencyStrategy());
        }
    }

    @Nested
    @DisplayName("CacheConfig builder")
    class CacheConfigBuilderTest {

        @Test
        @DisplayName("should build config with default values")
        void shouldBuildWithDefaults() {
            CacheConfig config = CacheConfig.builder().build();

            assertEquals(10_000, config.getL1MaxSize());
            assertEquals(Duration.ofMinutes(5), config.getL1ExpireAfterWrite());
            assertEquals(Duration.ofHours(1), config.getL2ExpireAfterWrite());
            assertEquals("redis://localhost:6379", config.getRedisUri());
            assertEquals("cache:", config.getKeyPrefix());
            assertEquals(ConsistencyStrategy.WRITE_THROUGH, config.getConsistencyStrategy());
        }

        @Test
        @DisplayName("should build config with custom values")
        void shouldBuildWithCustomValues() {
            CacheConfig config = CacheConfig.builder()
                    .l1MaxSize(5_000)
                    .l1ExpireAfterWrite(Duration.ofMinutes(10))
                    .l2ExpireAfterWrite(Duration.ofHours(2))
                    .redisUri("redis://custom:6380")
                    .keyPrefix("myapp:")
                    .consistencyStrategy(ConsistencyStrategy.WRITE_BEHIND)
                    .build();

            assertEquals(5_000, config.getL1MaxSize());
            assertEquals(Duration.ofMinutes(10), config.getL1ExpireAfterWrite());
            assertEquals(Duration.ofHours(2), config.getL2ExpireAfterWrite());
            assertEquals("redis://custom:6380", config.getRedisUri());
            assertEquals("myapp:", config.getKeyPrefix());
            assertEquals(ConsistencyStrategy.WRITE_BEHIND, config.getConsistencyStrategy());
        }

        @Test
        @DisplayName("should generate correct invalidation channel")
        void shouldGenerateCorrectInvalidationChannel() {
            CacheConfig config = CacheConfig.builder()
                    .keyPrefix("myapp:")
                    .build();

            assertEquals("cache:invalidate:myapp:", config.getInvalidationChannel());
        }

        @Test
        @DisplayName("should reject invalid L1 max size")
        void shouldRejectInvalidL1MaxSize() {
            assertThrows(IllegalArgumentException.class, () ->
                    CacheConfig.builder().l1MaxSize(0).build());
            assertThrows(IllegalArgumentException.class, () ->
                    CacheConfig.builder().l1MaxSize(-1).build());
        }

        @Test
        @DisplayName("should reject null values")
        void shouldRejectNullValues() {
            assertThrows(NullPointerException.class, () ->
                    CacheConfig.builder().l1ExpireAfterWrite(null).build());
            assertThrows(NullPointerException.class, () ->
                    CacheConfig.builder().l2ExpireAfterWrite(null).build());
            assertThrows(NullPointerException.class, () ->
                    CacheConfig.builder().redisUri(null).build());
            assertThrows(NullPointerException.class, () ->
                    CacheConfig.builder().keyPrefix(null).build());
            assertThrows(NullPointerException.class, () ->
                    CacheConfig.builder().consistencyStrategy(null).build());
        }
    }
}
