package com.sakshi.notificationservice.service;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Prevents the same notification from being sent more than once.
 *
 * How it works:
 *   - When a notification arrives, we try to SET a Redis key for its ID.
 *   - SETNX (Set if Not eXists): only writes the key if it doesn't already exist.
 *   - If the write succeeds → first time seeing this ID → process it.
 *   - If the write fails  → key already exists → duplicate → skip it.
 *   - TTL ensures the key auto-deletes after 24 hours (no manual cleanup needed).
 */
@Service
@RequiredArgsConstructor
public class DeduplicationService {

    private final StringRedisTemplate redisTemplate;

    @Value("${notification.dedup.ttl-seconds}")
    private long ttlSeconds;

    /**
     * Returns true if this notificationId has already been processed (duplicate).
     * Returns false if this is a new, unseen notificationId.
     */
    public boolean isDuplicate(String notificationId) {
        String key = "notif:dedup:" + notificationId;

        // setIfAbsent = SETNX under the hood
        // Returns true  → key was NEW, we just set it  → NOT a duplicate
        // Returns false → key already existed         → IS a duplicate
        Boolean isNew = redisTemplate.opsForValue()
                .setIfAbsent(key, "1", Duration.ofSeconds(ttlSeconds));

        return Boolean.FALSE.equals(isNew);
    }
}
