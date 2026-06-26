package com.relayhub.queue;

import com.relayhub.delivery.DeliveryProcessingResult;
import com.relayhub.delivery.DeliveryWorker;
import com.relayhub.shared.NamedThreadFactory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
public class DeliveryRequestedPoller implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(DeliveryRequestedPoller.class);

    private final DeliveryWorker deliveryWorker;
    private final ObjectMapper objectMapper;
    private final String bootstrapServers;
    private final String groupId;
    private final Duration pollTimeout;
    private final AtomicBoolean running = new AtomicBoolean();
    private final NamedThreadFactory threadFactory = new NamedThreadFactory("relayhub-kafka-consumer");
    private volatile KafkaConsumer<String, String> consumer;
    private volatile Thread thread;

    public DeliveryRequestedPoller(
        DeliveryWorker deliveryWorker,
        ObjectMapper objectMapper,
        @Value("${relayhub.kafka.bootstrap-servers}") String bootstrapServers,
        @Value("${relayhub.kafka.consumer-group}") String groupId,
        @Value("${relayhub.kafka.poll-timeout-ms}") long pollTimeoutMs
    ) {
        this.deliveryWorker = deliveryWorker;
        this.objectMapper = objectMapper;
        this.bootstrapServers = bootstrapServers;
        this.groupId = groupId;
        this.pollTimeout = Duration.ofMillis(pollTimeoutMs);
    }

    @Override
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        thread = threadFactory.newThread(this::pollLoop);
        thread.start();
    }

    @Override
    public synchronized void stop() {
        running.set(false);
        KafkaConsumer<String, String> activeConsumer = consumer;
        if (activeConsumer != null) {
            activeConsumer.wakeup();
        }
        Thread activeThread = thread;
        if (activeThread != null) {
            try {
                activeThread.join(5_000);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    private void pollLoop() {
        try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(consumerProperties())) {
            consumer = kafkaConsumer;
            kafkaConsumer.subscribe(List.of(DeliveryRequestedMessage.TOPIC));
            while (running.get()) {
                for (ConsumerRecord<String, String> record : kafkaConsumer.poll(pollTimeout)) {
                    if (!running.get()) {
                        return;
                    }
                    handle(record, kafkaConsumer);
                }
            }
        } catch (WakeupException exception) {
            if (running.get()) {
                log.warn("delivery requested poller was woken unexpectedly", exception);
            }
        } catch (Exception exception) {
            log.error("delivery requested poller stopped after failure", exception);
        } finally {
            consumer = null;
            running.set(false);
        }
    }

    private void handle(ConsumerRecord<String, String> record, KafkaConsumer<String, String> kafkaConsumer)
        throws JacksonException {
        DeliveryRequestedMessage message = objectMapper.readValue(record.value(), DeliveryRequestedMessage.class);
        if (message.messageVersion() != 1) {
            throw new IllegalArgumentException("unsupported delivery requested message version");
        }

        DeliveryProcessingResult result = deliveryWorker.process(message.deliveryId());
        if (result.durableDisposition()) {
            // Commit only after PostgreSQL contains either the claim/attempt outcome or a durable no-op state.
            kafkaConsumer.commitSync(Map.of(
                new TopicPartition(record.topic(), record.partition()),
                new OffsetAndMetadata(record.offset() + 1)
            ));
        }
    }

    private Map<String, Object> consumerProperties() {
        return Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ConsumerConfig.GROUP_ID_CONFIG, groupId,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1,
            ConsumerConfig.CLIENT_ID_CONFIG, "relayhub-delivery-requested-consumer"
        );
    }
}
