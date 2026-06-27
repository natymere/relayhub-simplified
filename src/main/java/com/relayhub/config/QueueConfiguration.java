package com.relayhub.config;

import com.relayhub.queue.DeliveryRequestedMessage;
import com.relayhub.queue.DeliveryDeadLetteredMessage;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

@Configuration
class QueueConfiguration {
    @Bean
    @ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
    KafkaAdmin kafkaAdmin(@Value("${relayhub.kafka.bootstrap-servers}") String bootstrapServers) {
        KafkaAdmin admin = new KafkaAdmin(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
        admin.setFatalIfBrokerNotAvailable(false);
        return admin;
    }

    @Bean
    @ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
    NewTopic deliveryRequestedTopic() {
        return TopicBuilder.name(DeliveryRequestedMessage.TOPIC)
            .partitions(1)
            .replicas(1)
            .build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
    NewTopic deliveryDeadLetteredTopic() {
        return TopicBuilder.name(DeliveryDeadLetteredMessage.TOPIC)
            .partitions(1)
            .replicas(1)
            .build();
    }

    @Bean
    @ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
    ProducerFactory<String, String> producerFactory(
        @Value("${relayhub.kafka.bootstrap-servers}") String bootstrapServers
    ) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "relayhub-outbox-publisher");
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    @ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
    KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}
