package com.sakshi.notificationservice.service;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Sliding Window Rate Limiter using Redis Sorted Sets.
 *
 * How it works:
 *   - For each (userId, notificationType) pair, we maintain a Redis Sorted Set.
 *   - Each entry in the set is a timestamp of when a notification was sent.
 *   - To check the rate limit:
 *       1. Remove all entries older than 1 hour (outside the sliding window).
 *       2. Count remaining entries — if >= maxPerHour, user is rate limited.
 *       3. Otherwise, add current timestamp and allow the notification.
 *
 * Example: user-42 can receive at most 5 PAYMENT_FAILED emails per hour.
 */
@Service
@RequiredArgsConstructor
public class RateLimiterService {

    private final StringRedisTemplate redisTemplate;

    @Value("${notification.rate-limit.max-per-hour}")
    private int maxPerHour;

    private static final long ONE_HOUR_MS = 3_600_000L;

    /**
     * Returns true if the user has exceeded their notification quota (should be blocked).
     * Returns false if the notification is allowed.
     */
    public boolean isRateLimited(String userId, String type) {
        String key = "notif:ratelimit:" + userId + ":" + type;
        long now = System.currentTimeMillis();
        long windowStart = now - ONE_HOUR_MS;

        // Step 1: Remove timestamps outside the 1-hour sliding window
        redisTemplate.opsForZSet().removeRangeByScore(key, 0, windowStart);

        // Step 2: Count how many notifications were sent in the last hour
        Long count = redisTemplate.opsForZSet().count(key, windowStart, now);

        if (count != null && count >= maxPerHour) {
            return true; // rate limited
        }

        // Step 3: Record this notification attempt (score = timestamp for ordering)
        redisTemplate.opsForZSet().add(key, String.valueOf(now), now);
        redisTemplate.expire(key, Duration.ofHours(2)); // auto-cleanup

        return false; // allowed
    }
}
