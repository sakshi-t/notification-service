package com.sakshi.notificationservice.repository;

import com.sakshi.notificationservice.model.NotificationLog;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface NotificationLogRepository extends JpaRepository<NotificationLog, String> {

    List<NotificationLog> findByUserId(String userId);

    List<NotificationLog> findByNotificationId(String notificationId);
}
