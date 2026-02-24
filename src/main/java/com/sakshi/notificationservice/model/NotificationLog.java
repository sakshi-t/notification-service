package com.sakshi.notificationservice.model;

import jakarta.persistence.*;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * Audit log — every notification attempt is saved here with its outcome.
 * Status values: SENT | DUPLICATE | RATE_LIMITED | FAILED
 */
@Entity
@Table(name = "notification_logs")
@Data
public class NotificationLog {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;

    @Column(nullable = false)
    private String notificationId;

    @Column(nullable = false)
    private String userId;

    private String email;
    private String type;

    @Column(nullable = false)
    private String status;

    private LocalDateTime createdAt;

    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
    }
}
