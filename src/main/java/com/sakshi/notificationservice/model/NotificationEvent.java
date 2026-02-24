package com.sakshi.notificationservice.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * The event object published to Kafka by any upstream service.
 * Example payload:
 * {
 *   "notificationId": "uuid-123",
 *   "userId": "user-42",
 *   "email": "user@example.com",
 *   "type": "PAYMENT_FAILED",
 *   "payload": { "name": "Sakshi", "amount": "499" },
 *   "timestamp": 1700000000000
 * }
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class NotificationEvent {

    private String notificationId;      // UUID — used for deduplication
    private String userId;              // used for rate limiting
    private String email;               // recipient
    private String type;                // PAYMENT_FAILED | ORDER_PLACED | etc.
    private Map<String, String> payload; // template variables (name, amount, orderId...)
    private long timestamp;
}
