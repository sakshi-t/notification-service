package com.sakshi.notificationservice;

import com.sakshi.notificationservice.service.DeduplicationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DeduplicationServiceTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @InjectMocks
    private DeduplicationService deduplicationService;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(deduplicationService, "ttlSeconds", 86400L);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
    }

    @Test
    void newNotification_shouldNotBeDuplicate() {
        // Redis returns true = key was new (setIfAbsent succeeded)
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenReturn(true);

        assertFalse(deduplicationService.isDuplicate("notif-new-123"));
    }

    @Test
    void sameNotification_shouldBeDuplicate() {
        // Redis returns false = key already existed (setIfAbsent failed)
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenReturn(false);

        assertTrue(deduplicationService.isDuplicate("notif-seen-456"));
    }

    @Test
    void deduplication_usesCorrectRedisKey() {
        when(valueOperations.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenReturn(true);

        deduplicationService.isDuplicate("abc-123");

        verify(valueOperations).setIfAbsent(
                eq("notif:dedup:abc-123"),
                eq("1"),
                eq(Duration.ofSeconds(86400))
        );
    }
}
