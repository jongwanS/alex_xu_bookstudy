package com.massivetraffic.jongwan.ratelimiter;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-key token bucket rate limiter. Each key (e.g. "rule:userId") gets its own
 * TokenBucketRateLimiter, created lazily with the configured capacity and refill rate.
 */
public class KeyedTokenBucketRateLimiter {

    private final long capacity;
    private final double refillPerSecond;
    private final ConcurrentHashMap<String, TokenBucketRateLimiter> buckets = new ConcurrentHashMap<>();

    public KeyedTokenBucketRateLimiter(long capacity, double refillPerSecond) {
        // validate eagerly; the bucket constructor performs the same check
        new TokenBucketRateLimiter(capacity, refillPerSecond);
        this.capacity = capacity;
        this.refillPerSecond = refillPerSecond;
    }

    /** Returns true if the request for this key is allowed, false if it should be rejected (HTTP 429). */
    public boolean tryAcquire(String key) {
        return buckets.computeIfAbsent(key, k -> new TokenBucketRateLimiter(capacity, refillPerSecond))
                .tryAcquire();
    }
}
