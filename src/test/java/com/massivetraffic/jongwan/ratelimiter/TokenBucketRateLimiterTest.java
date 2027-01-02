package com.massivetraffic.jongwan.ratelimiter;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class TokenBucketRateLimiterTest {

    @Test
    void allowsUpToCapacityThenRejects() {
        // refill is very slow so no token is restored during the test
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(3, 0.001);

        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
    }

    @Test
    void refillsOverTime() throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(2, 100.0); // 100 tokens/s
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());

        Thread.sleep(100); // ~10 tokens worth of refill, capped at capacity 2

        assertTrue(limiter.tryAcquire());
    }

    @Test
    void neverExceedsCapacityAfterLongIdle() throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(3, 1000.0);
        assertTrue(limiter.tryAcquire()); // 2 left

        Thread.sleep(50); // would refill ~50 tokens without the cap

        assertEquals(3, limiter.remaining());
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertTrue(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire());
    }

    @Test
    void consumesOneTokenPerRequest() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(5, 0.001);
        assertEquals(5, limiter.remaining());

        assertTrue(limiter.tryAcquire());
        assertEquals(4, limiter.remaining());

        assertTrue(limiter.tryAcquire());
        assertEquals(3, limiter.remaining());

        // rejected requests must not consume tokens
        for (int i = 0; i < 3; i++) {
            assertTrue(limiter.tryAcquire());
        }
        assertEquals(0, limiter.remaining());
        assertFalse(limiter.tryAcquire());
        assertEquals(0, limiter.remaining());
    }

    @Test
    void concurrentAccessNeverExceedsCapacity() throws Exception {
        final int capacity = 50;
        final int threads = 16;
        final int requests = 400;
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(capacity, 0.001);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        try {
            for (int i = 0; i < requests; i++) {
                Callable<Boolean> task = () -> {
                    start.await();
                    return limiter.tryAcquire();
                };
                results.add(pool.submit(task));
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
        assertThrows(IllegalArgumentException.class, () -> new TokenBucketRateLimiter(0, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new TokenBucketRateLimiter(-1, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new TokenBucketRateLimiter(1, 0.0));
        assertThrows(IllegalArgumentException.class, () -> new TokenBucketRateLimiter(1, -0.5));
    }
}
