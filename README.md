# Hierarchical Cache Library

A Java 17 library managing L1 (local) and L2 (Redis) caches with write-through consistency and distributed invalidation via pub/sub.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                   HierarchicalCache                     │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐ │
│  │  L1 Cache   │◄───│ Coordinator │───►│  L2 Cache   │ │
│  │ (Caffeine)  │    │             │    │  (Redis)    │ │
│  └─────────────┘    └──────┬──────┘    └─────────────┘ │
│                            │                            │
│                   ┌────────▼────────┐                  │
│                   │ InvalidationBus │                  │
│                   │ (Redis Pub/Sub) │                  │
│                   └─────────────────┘                  │
└─────────────────────────────────────────────────────────┘
```

## Features

- **Two-tier caching**: Fast local L1 cache (Caffeine) backed by distributed L2 cache (Redis)
- **Configurable consistency strategies**: WRITE_THROUGH, WRITE_BEHIND, INVALIDATION
- **Runtime strategy switching**: Change consistency strategy without restart
- **Distributed invalidation**: Redis pub/sub for cross-instance cache synchronization
- **JSON serialization**: Jackson-based serialization with Java Time support

## Dependencies

- **Caffeine** - High-performance local cache (L1)
- **Lettuce** - Async Redis client (L2 + pub/sub)
- **Jackson** - JSON serialization

## Installation

Add to your `pom.xml`:

```xml
<dependency>
    <groupId>com.cache</groupId>
    <artifactId>hierarchical-cache</artifactId>
    <version>1.0.0-SNAPSHOT</version>
</dependency>
```

## Quick Start

```java
// Configure the cache
CacheConfig config = CacheConfig.builder()
    .l1MaxSize(10_000)
    .l1ExpireAfterWrite(Duration.ofMinutes(5))
    .l2ExpireAfterWrite(Duration.ofHours(1))
    .redisUri("redis://localhost:6379")
    .keyPrefix("myapp:")
    .consistencyStrategy(ConsistencyStrategy.WRITE_THROUGH)
    .build();

// Create cache instance
HierarchicalCache<String, User> cache = new HierarchicalCache<>(
    config, String.class, User.class);

// Use the cache
cache.put("user:123", user);
Optional<User> result = cache.get("user:123");
cache.invalidate("user:123");

// Change strategy at runtime
cache.setConsistencyStrategy(ConsistencyStrategy.WRITE_BEHIND);

// Clean up
cache.close();
```

## Consistency Strategies

| Strategy | Behavior | Trade-off |
|----------|----------|-----------|
| `WRITE_THROUGH` | Sync write to L1 + L2 | Strong consistency, higher write latency |
| `WRITE_BEHIND` | Write L1 immediately, L2 async | Lower latency, risk of data loss on crash |
| `INVALIDATION` | Write L2, invalidate L1 | L2 is source of truth, good for read-heavy |

### WRITE_THROUGH (default)
```
put(key, value):
  1. Write to L2 (Redis) with TTL  [sync]
  2. Write to L1 (Caffeine)
  3. Publish invalidation to bus
```

### WRITE_BEHIND
```
put(key, value):
  1. Write to L1 (Caffeine)        [immediate]
  2. Queue async write to L2       [background thread]
  3. Publish invalidation to bus
```

### INVALIDATION
```
put(key, value):
  1. Write to L2 (Redis) only
  2. Invalidate L1 (remove if present)
  3. Publish invalidation to bus
```

### get(key) - same for all strategies
```
  1. Check L1 → if hit, return
  2. Check L2 → if hit, populate L1, return
  3. Return empty/null
```

## Configuration Options

| Option | Default | Description |
|--------|---------|-------------|
| `l1MaxSize` | 10,000 | Maximum entries in L1 cache |
| `l1ExpireAfterWrite` | 5 minutes | L1 entry TTL |
| `l2ExpireAfterWrite` | 1 hour | L2 entry TTL |
| `redisUri` | redis://localhost:6379 | Redis connection URI |
| `keyPrefix` | cache: | Prefix for Redis keys |
| `consistencyStrategy` | WRITE_THROUGH | Initial consistency strategy |

## Building

```bash
./mvnw compile
```

## Testing

```bash
./mvnw test
```

Note: Integration tests require Redis running locally.

## License

MIT
