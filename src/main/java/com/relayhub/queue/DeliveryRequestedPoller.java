package com.relayhub.queue;

import com.relayhub.config.LifecyclePhases;
import com.relayhub.config.RelayHubProperties;
import com.relayhub.delivery.DeliveryRepository;
import com.relayhub.delivery.DeliveryProcessingResult;
import com.relayhub.delivery.DeliveryWorker;
import com.relayhub.delivery.DeliveryWorkerExecutor;
import com.relayhub.dlq.InvalidKafkaMessageService;
import com.relayhub.shared.NamedThreadFactory;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
@ConditionalOnProperty(prefix = "relayhub.queue", name = "enabled", havingValue = "true")
public class DeliveryRequestedPoller implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(DeliveryRequestedPoller.class);

    private final DeliveryWorker deliveryWorker;
    private final DeliveryWorkerExecutor deliveryWorkerExecutor;
    private final DeliveryRepository deliveryRepository;
    private final InvalidKafkaMessageService invalidKafkaMessageService;
    private final ObjectMapper objectMapper;
    private final String bootstrapServers;
    private final String groupId;
    private final Duration pollTimeout;
    private final int maxPollRecords;
    private final ContiguousOffsetTracker offsetTracker = new ContiguousOffsetTracker();
    private final BlockingQueue<OffsetCompletion> completions;
    private final Set<TopicPartition> pausedPartitions = new HashSet<>();
    private final Set<TopicPartition> blockedPartitions = new HashSet<>();
    private final AtomicInteger pausedPartitionCount = new AtomicInteger();
    private final AtomicLong consumerLagMax = new AtomicLong();
    private final AtomicBoolean running = new AtomicBoolean();
    private final NamedThreadFactory threadFactory = new NamedThreadFactory("relayhub-kafka-consumer");
    private volatile KafkaConsumer<String, String> consumer;
    private volatile Thread thread;

    public DeliveryRequestedPoller(
        DeliveryWorker deliveryWorker,
        DeliveryWorkerExecutor deliveryWorkerExecutor,
        DeliveryRepository deliveryRepository,
        InvalidKafkaMessageService invalidKafkaMessageService,
        ObjectMapper objectMapper,
        MeterRegistry meterRegistry,
        RelayHubProperties properties
    ) {
        this.deliveryWorker = deliveryWorker;
        this.deliveryWorkerExecutor = deliveryWorkerExecutor;
        this.deliveryRepository = deliveryRepository;
        this.invalidKafkaMessageService = invalidKafkaMessageService;
        this.objectMapper = objectMapper;
        this.bootstrapServers = properties.kafka().bootstrapServers();
        this.groupId = properties.kafka().consumerGroup();
        this.pollTimeout = properties.kafka().pollTimeout();
        this.maxPollRecords = properties.kafka().maxPollRecords();
        this.completions = new ArrayBlockingQueue<>(deliveryWorkerExecutor.totalCapacity());
        Gauge.builder("relayhub.kafka.paused.partitions", pausedPartitionCount, AtomicInteger::get)
            .description("Kafka partitions paused because local delivery capacity is exhausted")
            .register(meterRegistry);
        Gauge.builder("relayhub.kafka.consumer.lag.max", consumerLagMax, AtomicLong::get)
            .description("Maximum broker backlog behind the consumer's current position")
            .register(meterRegistry);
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

    @Override
    public int getPhase() {
        return LifecyclePhases.KAFKA_INTAKE;
    }

    private void pollLoop() {
        try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(consumerProperties())) {
            consumer = kafkaConsumer;
            kafkaConsumer.subscribe(List.of(DeliveryRequestedMessage.TOPIC), rebalanceListener());
            while (running.get()) {
                drainCompletionsAndCommit(kafkaConsumer);
                updatePauseState(kafkaConsumer);
                ConsumerRecords<String, String> records = kafkaConsumer.poll(pollTimeout);
                updateConsumerLag(kafkaConsumer);
                if (!running.get()) {
                    return;
                }
                handle(records, kafkaConsumer);
                drainCompletionsAndCommit(kafkaConsumer);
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

    private ConsumerRebalanceListener rebalanceListener() {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                offsetTracker.revoked(partitions);
                pausedPartitions.removeAll(partitions);
                blockedPartitions.removeAll(partitions);
                pausedPartitionCount.set(pausedPartitions.size());
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                offsetTracker.assigned(partitions);
            }
        };
    }

    private void handle(ConsumerRecords<String, String> records, KafkaConsumer<String, String> kafkaConsumer) {
        Map<TopicPartition, Long> unsubmitted = new HashMap<>();
        List<TopicPartition> newlyPaused = new ArrayList<>();
        for (ConsumerRecord<String, String> record : records) {
            if (!running.get()) {
                return;
            }
            TopicPartition partition = new TopicPartition(record.topic(), record.partition());
            if (unsubmitted.containsKey(partition)) {
                unsubmitted.merge(partition, record.offset(), Math::min);
                continue;
            }
            if (!submit(record, partition)) {
                unsubmitted.put(partition, record.offset());
                newlyPaused.add(partition);
            }
        }
        for (Map.Entry<TopicPartition, Long> entry : unsubmitted.entrySet()) {
            kafkaConsumer.seek(entry.getKey(), entry.getValue());
        }
        pause(kafkaConsumer, newlyPaused);
    }

    private boolean submit(ConsumerRecord<String, String> record, TopicPartition partition) {
        DeliveryRequestedMessage message;
        try {
            message = objectMapper.readValue(record.value(), DeliveryRequestedMessage.class);
        } catch (RuntimeException exception) {
            return disposeInvalid(record, partition, "MALFORMED_JSON");
        }
        if (message.messageVersion() != 1) {
            return disposeInvalid(record, partition, "UNSUPPORTED_VERSION");
        }
        if (
            message.eventId() == null
                || message.destinationId() == null
                || message.deliveryId() == null
                || message.createdAt() == null
        ) {
            return disposeInvalid(record, partition, "MISSING_REQUIRED_FIELD");
        }

        Optional<Boolean> identityMatch;
        try {
            identityMatch = deliveryRepository.messageIdentityMatches(
                message.deliveryId(),
                message.eventId(),
                message.destinationId()
            );
        } catch (RuntimeException exception) {
            log.warn(
                "delivery message validation failed; source offset remains uncommitted topic={} partition={} offset={}",
                record.topic(),
                record.partition(),
                record.offset(),
                exception
            );
            return false;
        }
        if (identityMatch.isEmpty()) {
            return disposeInvalid(record, partition, "MISSING_DELIVERY");
        }
        if (!identityMatch.get()) {
            return disposeInvalid(record, partition, "DELIVERY_IDENTITY_MISMATCH");
        }

        if (!deliveryWorkerExecutor.tryReserve()) {
            return false;
        }

        offsetTracker.submitted(partition, record.offset());
        boolean submitted = deliveryWorkerExecutor.executeReserved(() -> process(record, partition, message.deliveryId()));
        if (!submitted) {
            offsetTracker.cancel(partition, record.offset());
            return false;
        }
        return true;
    }

    private boolean disposeInvalid(
        ConsumerRecord<String, String> record,
        TopicPartition partition,
        String reasonCode
    ) {
        try {
            invalidKafkaMessageService.dispose(
                record.topic(),
                record.partition(),
                record.offset(),
                reasonCode
            );
            offsetTracker.submitted(partition, record.offset());
            offsetTracker.completed(partition, record.offset());
            log.atWarn()
                .addKeyValue("topic", record.topic())
                .addKeyValue("partition", record.partition())
                .addKeyValue("offset", record.offset())
                .addKeyValue("reason_code", reasonCode)
                .log("invalid Kafka message was durably disposed");
            return true;
        } catch (RuntimeException exception) {
            log.error(
                "invalid Kafka message disposition failed; source offset remains uncommitted topic={} partition={} offset={} reason={}",
                record.topic(),
                record.partition(),
                record.offset(),
                reasonCode,
                exception
            );
            return false;
        }
    }

    private void process(ConsumerRecord<String, String> record, TopicPartition partition, UUID deliveryId) {
        DeliveryProcessingResult result;
        try {
            result = deliveryWorker.process(deliveryId);
        } catch (RuntimeException exception) {
            log.error(
                "delivery worker failed without durable disposition topic={} partition={} offset={} deliveryId={}",
                record.topic(),
                record.partition(),
                record.offset(),
                deliveryId,
                exception
            );
            result = DeliveryProcessingResult.notDurable("WORKER_EXCEPTION");
        }
        try {
            // Keep completion handoff bounded without discarding the durable result that unlocks offset progress.
            completions.put(new OffsetCompletion(partition, record.offset(), result));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.warn(
                "delivery completion handoff was interrupted; offset remains uncommitted topic={} partition={} offset={} deliveryId={}",
                record.topic(),
                record.partition(),
                record.offset(),
                deliveryId,
                exception
            );
        }
    }

    private void drainCompletionsAndCommit(KafkaConsumer<String, String> kafkaConsumer) {
        OffsetCompletion completion;
        while ((completion = completions.poll()) != null) {
            if (completion.result().durableDisposition()) {
                offsetTracker.completed(completion.partition(), completion.offset());
            } else {
                blockedPartitions.add(completion.partition());
                pause(kafkaConsumer, List.of(completion.partition()));
            }
        }
        Map<TopicPartition, OffsetAndMetadata> committable = offsetTracker.committableOffsets();
        if (!committable.isEmpty()) {
            // Commits stay contiguous per partition even when worker completions arrive out of order.
            kafkaConsumer.commitSync(committable);
        }
    }

    private void updatePauseState(KafkaConsumer<String, String> kafkaConsumer) {
        Set<TopicPartition> assignment = kafkaConsumer.assignment();
        if (assignment.isEmpty()) {
            pausedPartitionCount.set(pausedPartitions.size());
            return;
        }
        if (deliveryWorkerExecutor.availableCapacity() == 0) {
            pause(kafkaConsumer, assignment);
            return;
        }
        if (!pausedPartitions.isEmpty()) {
            Set<TopicPartition> resumable = new HashSet<>(pausedPartitions);
            resumable.removeAll(blockedPartitions);
            if (!resumable.isEmpty()) {
                kafkaConsumer.resume(resumable);
                pausedPartitions.removeAll(resumable);
                pausedPartitionCount.set(pausedPartitions.size());
            }
        }
    }

    private void pause(KafkaConsumer<String, String> kafkaConsumer, Collection<TopicPartition> partitions) {
        List<TopicPartition> toPause = partitions.stream()
            .filter(partition -> !pausedPartitions.contains(partition))
            .toList();
        if (!toPause.isEmpty()) {
            kafkaConsumer.pause(toPause);
            pausedPartitions.addAll(toPause);
            pausedPartitionCount.set(pausedPartitions.size());
        }
    }

    private void updateConsumerLag(KafkaConsumer<String, String> kafkaConsumer) {
        kafkaConsumer.metrics().forEach((name, metric) -> {
            if ("records-lag-max".equals(name.name()) && metric.metricValue() instanceof Number value) {
                consumerLagMax.set(Math.max(0L, Math.round(value.doubleValue())));
            }
        });
    }

    private Map<String, Object> consumerProperties() {
        return Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
            ConsumerConfig.GROUP_ID_CONFIG, groupId,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords,
            ConsumerConfig.CLIENT_ID_CONFIG, "relayhub-delivery-requested-consumer"
        );
    }

    private record OffsetCompletion(
        TopicPartition partition,
        long offset,
        DeliveryProcessingResult result
    ) {
    }
}
