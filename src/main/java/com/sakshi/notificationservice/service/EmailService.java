package com.sakshi.notificationservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

/**
 * Sends emails via SMTP.
 * Locally: connects to MailHog (localhost:1025) — view emails at http://localhost:8025
 * Production: swap mail config in application.yml to point to AWS SES SMTP endpoint.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class EmailService {

    private final JavaMailSender mailSender;

    public void send(String to, String subject, String body) {
        SimpleMailMessage message = new SimpleMailMessage();
        message.setTo(to);
        message.setSubject(subject);
        message.setText(body);
        message.setFrom("notifications@app.com");

        mailSender.send(message);
        log.info("Email sent to {}: {}", to, subject);
    }
}
