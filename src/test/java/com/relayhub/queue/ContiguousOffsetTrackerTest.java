package com.relayhub.queue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class ContiguousOffsetTrackerTest {
    @Test
    void laterCompletionCannotCommitPastEarlierUnfinishedOffset() {
        ContiguousOffsetTracker tracker = new ContiguousOffsetTracker();
        TopicPartition partition = new TopicPartition(DeliveryRequestedMessage.TOPIC, 0);
        tracker.assigned(List.of(partition));
        tracker.submitted(partition, 10);
        tracker.submitted(partition, 11);

        tracker.completed(partition, 11);

        assertThat(tracker.committableOffsets()).isEmpty();

        tracker.completed(partition, 10);

        Map<TopicPartition, OffsetAndMetadata> committable = tracker.committableOffsets();
        assertThat(committable).containsOnlyKeys(partition);
        assertThat(committable.get(partition).offset()).isEqualTo(12);
    }

    @Test
    void cancelledOffsetBlocksCommitUntilItIsSubmittedAndCompletedAgain() {
        ContiguousOffsetTracker tracker = new ContiguousOffsetTracker();
        TopicPartition partition = new TopicPartition(DeliveryRequestedMessage.TOPIC, 0);
        tracker.assigned(List.of(partition));
        tracker.submitted(partition, 20);
        tracker.submitted(partition, 21);
        tracker.cancel(partition, 20);
        tracker.completed(partition, 21);

        assertThat(tracker.committableOffsets()).isEmpty();

        tracker.submitted(partition, 20);
        tracker.completed(partition, 20);

        Map<TopicPartition, OffsetAndMetadata> committable = tracker.committableOffsets();
        assertThat(committable.get(partition).offset()).isEqualTo(22);
    }
}
