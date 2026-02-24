package com.sakshi.notificationservice.controller;

import com.sakshi.notificationservice.model.NotificationEvent;
import com.sakshi.notificationservice.model.NotificationLog;
import com.sakshi.notificationservice.repository.NotificationLogRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

/**
 * REST API for:
 *   POST /api/notifications/publish  — publish a test event to Kafka
 *   GET  /api/notifications/logs     — view audit log from PostgreSQL
 */
@RestController
@RequestMapping("/api/notifications")
@RequiredArgsConstructor
public class NotificationController {

    private final KafkaTemplate<String, NotificationEvent> kafkaTemplate;
    private final NotificationLogRepository logRepository;

    @Value("${notification.kafka.topic}")
    private String topic;

    /**
     * Publish a notification event to Kafka.
     * The consumer will pick it up asynchronously.
     *
     * Example request body:
     * {
     *   "userId": "user-42",
     *   "email": "test@example.com",
     *   "type": "PAYMENT_FAILED",
     *   "payload": { "name": "Sakshi", "amount": "499" }
     * }
     */
    @PostMapping("/publish")
    public ResponseEntity<String> publish(@RequestBody NotificationEvent event) {
        if (event.getNotificationId() == null) {
            event.setNotificationId(UUID.randomUUID().toString());
        }
        event.setTimestamp(System.currentTimeMillis());

        kafkaTemplate.send(topic, event.getNotificationId(), event);
        return ResponseEntity.ok("Event published: " + event.getNotificationId());
    }

    /**
     * Fetch all notification logs from PostgreSQL (audit trail).
     */
    @GetMapping("/logs")
    public ResponseEntity<List<NotificationLog>> getLogs() {
        return ResponseEntity.ok(logRepository.findAll());
    }

    /**
     * Fetch logs for a specific user.
     */
    @GetMapping("/logs/{userId}")
    public ResponseEntity<List<NotificationLog>> getLogsByUser(@PathVariable String userId) {
        return ResponseEntity.ok(logRepository.findByUserId(userId));
    }
}
