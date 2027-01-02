package com.massivetraffic.jongwan.ratelimiter;

/**
 * Token bucket rate limiter (thread-safe, no external dependencies).
 * capacity: max burst size, refillPerSecond: steady refill rate.
 */
public class TokenBucketRateLimiter {

    private final long capacity;
    private final double refillPerNano;
    private double tokens;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(long capacity, double refillPerSecond) {
        if (capacity <= 0 || refillPerSecond <= 0) {
            throw new IllegalArgumentException("capacity and refillPerSecond must be positive");
        }
        this.capacity = capacity;
        this.refillPerNano = refillPerSecond / 1_000_000_000.0;
        this.tokens = capacity;
        this.lastRefillNanos = System.nanoTime();
    }

    /** Returns true if the request is allowed, false if it should be rejected (HTTP 429). */
    public synchronized boolean tryAcquire() {
        refill();
        if (tokens >= 1.0) {
            tokens -= 1.0;
            return true;
        }
        return false;
    }

    /** Remaining whole tokens (for X-Ratelimit-Remaining style headers). */
    public synchronized long remaining() {
        refill();
        return (long) Math.floor(tokens);
    }

    private void refill() {
        long now = System.nanoTime();
        long elapsed = now - lastRefillNanos;
        if (elapsed > 0) {
            /**
             tokens + (elapsed * refillPerNano) 전체 뜻
             기존에 남아 있던 토큰 + (방금 지난 시간 × 시간당 충전량) = 지금 시점의 토큰 총량
             */
            tokens = Math.min(capacity, tokens + elapsed * refillPerNano);
            lastRefillNanos = now;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(4, 1.0);
        for (int i = 1; i <= 6; i++) {
            System.out.println("request " + i + " -> " + (limiter.tryAcquire() ? "ALLOW" : "429"));
        }
        Thread.sleep(1000);
        System.out.println("after 1s -> " + (limiter.tryAcquire() ? "ALLOW" : "429"));
    }
}
