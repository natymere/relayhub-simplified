package com.relayhub.queue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class ContiguousOffsetTrackerTest {
    /**
     * Verifies that a later completed Kafka offset cannot advance the commit past an earlier unfinished offset.
     * This matters because a crash after such a commit would permanently skip unfinished work in that partition.
     */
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

    /**
     * Verifies that cancelling a failed handoff blocks commit until the same offset is submitted and completed later.
     * This matters because local saturation or rejection must not turn an unprocessed record into an acknowledged one.
     */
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
