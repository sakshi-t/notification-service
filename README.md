# Real-Time Notification & Alert Service

A backend microservice that consumes events from Kafka and delivers email notifications with deduplication, rate limiting, retry logic, and a Dead Letter Queue.

## Architecture

```
[Any Service] ──→ Kafka (notification-events topic)
                        │
              [NotificationConsumer - Spring Boot]
                        │
         ┌──────────────┼──────────────┐
       Redis          PostgreSQL     AWS SES / MailHog
  (dedup + rate     (audit logs)    (email delivery)
    limiting)
```

## Tech Stack

- **Java 17 + Spring Boot 3.2**
- **Apache Kafka** — event streaming / message queue
- **Redis** — deduplication (SETNX + TTL) and sliding window rate limiting
- **PostgreSQL** — notification audit log
- **MailHog** — fake SMTP server for local dev (view emails at `http://localhost:8025`)
- **Docker Compose** — one-command local setup

## Key Features

| Feature | Implementation |
|---------|---------------|
| Deduplication | Redis `SETNX` with 24hr TTL on `notificationId` |
| Rate Limiting | Redis Sorted Set sliding window (max 5/user/type/hour) |
| Retry on failure | Exponential backoff: 1s → 2s → 4s (max 3 attempts) |
| Dead Letter Queue | Failed events forwarded to `notification-events-dlq` Kafka topic |
| Audit Trail | Every attempt logged to PostgreSQL with status |

## Running Locally

**1. Start all infrastructure (Kafka, Redis, PostgreSQL, MailHog):**
```bash
docker-compose up -d
```

**2. Run the Spring Boot app:**
```bash
./mvnw spring-boot:run
```

**3. Publish a test notification:**
```bash
curl -X POST http://localhost:8080/api/notifications/publish \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user-42",
    "email": "test@example.com",
    "type": "PAYMENT_FAILED",
    "payload": { "name": "Sakshi", "amount": "499" }
  }'
```

**4. View the email at:** `http://localhost:8025` (MailHog UI)

**5. View audit logs:**
```bash
curl http://localhost:8080/api/notifications/logs
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/notifications/publish` | Publish event to Kafka |
| GET | `/api/notifications/logs` | Get all notification logs |
| GET | `/api/notifications/logs/{userId}` | Get logs for a specific user |

## Notification Types

| Type | Subject |
|------|---------|
| `PAYMENT_FAILED` | Payment Failed — Action Required |
| `ORDER_PLACED` | Your Order Has Been Placed |
| `ORDER_DELIVERED` | Your Order Has Been Delivered |

## Running Tests

```bash
./mvnw test
```

## Production Notes

To use AWS SES instead of MailHog, update `application.yml`:
```yaml
spring:
  mail:
    host: email-smtp.us-east-1.amazonaws.com
    port: 587
    username: YOUR_SES_SMTP_USERNAME
    password: YOUR_SES_SMTP_PASSWORD
    properties:
      mail.smtp.auth: true
      mail.smtp.starttls.enable: true
```
