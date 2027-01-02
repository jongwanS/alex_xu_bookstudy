package com.massivetraffic.jongwan.ratelimiter;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class KeyedTokenBucketRateLimiterTest {

    @Test
    void differentKeysDoNotAffectEachOther() {
        KeyedTokenBucketRateLimiter limiter = new KeyedTokenBucketRateLimiter(2, 0.001);
        assertTrue(limiter.tryAcquire("user:1"));
        assertTrue(limiter.tryAcquire("user:1"));
        assertFalse(limiter.tryAcquire("user:1"));

        // user:2 has its own full bucket
        assertTrue(limiter.tryAcquire("user:2"));
        assertTrue(limiter.tryAcquire("user:2"));
        assertFalse(limiter.tryAcquire("user:2"));
    }

    @Test
    void sameKeyIsLimitedAfterCapacity() {
        KeyedTokenBucketRateLimiter limiter = new KeyedTokenBucketRateLimiter(3, 0.001);
        assertTrue(limiter.tryAcquire("rule:u"));
        assertTrue(limiter.tryAcquire("rule:u"));
        assertTrue(limiter.tryAcquire("rule:u"));
        assertFalse(limiter.tryAcquire("rule:u"));
        assertFalse(limiter.tryAcquire("rule:u"));
    }

    @Test
    void concurrentCallsOnSameKeyNeverExceedCapacity() throws Exception {
        final int capacity = 50;
        final int threads = 16;
        final int requests = 400;
        KeyedTokenBucketRateLimiter limiter = new KeyedTokenBucketRateLimiter(capacity, 0.001);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        try {
            for (int i = 0; i < requests; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return limiter.tryAcquire("rule:shared");
                }));
            }
            start.countDown();

            int accepted = 0;
            for (Future<Boolean> f : results) {
                if (f.get(10, TimeUnit.SECONDS)) {
                    accepted++;
                }
            }
            assertEquals(capacity, accepted);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void rejectsInvalidArguments() {
        assertThrows(IllegalArgumentException.class, () -> new KeyedTokenBucketRateLimiter(0, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new KeyedTokenBucketRateLimiter(1, 0.0));
    }
}
