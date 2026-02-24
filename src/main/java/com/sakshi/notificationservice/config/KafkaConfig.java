package com.sakshi.notificationservice.config;

import com.sakshi.notificationservice.model.NotificationEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

@Configuration
public class KafkaConfig {

    @Value("${notification.kafka.topic}")
    private String topic;

    @Value("${notification.kafka.dlq-topic}")
    private String dlqTopic;

    // Auto-create the main topic on startup
    @Bean
    public NewTopic notificationTopic() {
        return TopicBuilder.name(topic)
                .partitions(3)      // 3 partitions = can run 3 consumers in parallel
                .replicas(1)
                .build();
    }

    // Auto-create the Dead Letter Queue topic on startup
    @Bean
    public NewTopic dlqTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public KafkaTemplate<String, NotificationEvent> kafkaTemplate(
            ProducerFactory<String, NotificationEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}
