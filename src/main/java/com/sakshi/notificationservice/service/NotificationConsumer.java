package com.sakshi.notificationservice.service;

import com.sakshi.notificationservice.model.NotificationEvent;
import com.sakshi.notificationservice.model.NotificationLog;
import com.sakshi.notificationservice.repository.NotificationLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Core of the service — reads events from Kafka and orchestrates:
 *   1. Deduplication check (Redis)
 *   2. Rate limit check    (Redis)
 *   3. Send email          (SMTP / AWS SES)
 *   4. Retry on failure    (exponential backoff)
 *   5. DLQ on final fail   (Kafka Dead Letter Queue)
 *   6. Audit log           (PostgreSQL)
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationConsumer {

    private final DeduplicationService deduplicationService;
    private final RateLimiterService rateLimiterService;
    private final EmailService emailService;
    private final NotificationLogRepository logRepository;
    private final KafkaTemplate<String, NotificationEvent> kafkaTemplate;

    @Value("${notification.kafka.dlq-topic}")
    private String dlqTopic;

    private static final int MAX_RETRIES = 3;

    @KafkaListener(topics = "${notification.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(NotificationEvent event) {
        log.info("Received event: id={}, type={}, user={}", event.getNotificationId(), event.getType(), event.getUserId());

        // Step 1: Skip if already processed (deduplication)
        if (deduplicationService.isDuplicate(event.getNotificationId())) {
            log.warn("Duplicate skipped: {}", event.getNotificationId());
            saveLog(event, "DUPLICATE");
            return;
        }

        // Step 2: Skip if user has hit their hourly quota (rate limiting)
        if (rateLimiterService.isRateLimited(event.getUserId(), event.getType())) {
            log.warn("Rate limited: userId={}, type={}", event.getUserId(), event.getType());
            saveLog(event, "RATE_LIMITED");
            return;
        }

        // Step 3: Send email with retry on failure
        sendWithRetry(event, 0);
    }

    private void sendWithRetry(NotificationEvent event, int attempt) {
        try {
            emailService.send(
                    event.getEmail(),
                    buildSubject(event.getType()),
                    buildBody(event)
            );
            saveLog(event, "SENT");
            log.info("Notification sent: {}", event.getNotificationId());

        } catch (Exception e) {
            if (attempt < MAX_RETRIES) {
                // Exponential backoff: 1s → 2s → 4s
                long backoffMs = (long) Math.pow(2, attempt) * 1000;
                log.warn("Send failed (attempt {}), retrying in {}ms: {}", attempt + 1, backoffMs, e.getMessage());
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                sendWithRetry(event, attempt + 1);

            } else {
                // All retries exhausted — send to Dead Letter Queue
                log.error("All retries failed for {}. Sending to DLQ.", event.getNotificationId());
                kafkaTemplate.send(dlqTopic, event.getNotificationId(), event);
                saveLog(event, "FAILED");
            }
        }
    }

    private void saveLog(NotificationEvent event, String status) {
        NotificationLog entry = new NotificationLog();
        entry.setNotificationId(event.getNotificationId());
        entry.setUserId(event.getUserId());
        entry.setEmail(event.getEmail());
        entry.setType(event.getType());
        entry.setStatus(status);
        logRepository.save(entry);
    }

    private String buildSubject(String type) {
        return switch (type) {
            case "PAYMENT_FAILED"  -> "Payment Failed — Action Required";
            case "ORDER_PLACED"    -> "Your Order Has Been Placed";
            case "ORDER_DELIVERED" -> "Your Order Has Been Delivered";
            default                -> "You Have a New Notification";
        };
    }

    private String buildBody(NotificationEvent event) {
        String name   = event.getPayload().getOrDefault("name", "User");
        String detail = switch (event.getType()) {
            case "PAYMENT_FAILED"  -> "Your payment of ₹" + event.getPayload().getOrDefault("amount", "N/A") + " has failed. Please retry.";
            case "ORDER_PLACED"    -> "Your order #" + event.getPayload().getOrDefault("orderId", "N/A") + " has been placed successfully.";
            case "ORDER_DELIVERED" -> "Your order #" + event.getPayload().getOrDefault("orderId", "N/A") + " has been delivered.";
            default                -> "You have a new notification from us.";
        };
        return "Hi " + name + ",\n\n" + detail + "\n\nRegards,\nTeam";
    }
}
