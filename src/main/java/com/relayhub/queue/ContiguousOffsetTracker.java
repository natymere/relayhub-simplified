package com.relayhub.queue;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

public class ContiguousOffsetTracker {
    private final Map<TopicPartition, PartitionOffsets> partitions = new HashMap<>();

    public synchronized void assigned(Collection<TopicPartition> assignedPartitions) {
        partitions.keySet().retainAll(assignedPartitions);
        for (TopicPartition partition : assignedPartitions) {
            partitions.computeIfAbsent(partition, ignored -> new PartitionOffsets());
        }
    }

    public synchronized void revoked(Collection<TopicPartition> revokedPartitions) {
        for (TopicPartition partition : revokedPartitions) {
            partitions.remove(partition);
        }
    }

    public synchronized void submitted(TopicPartition partition, long offset) {
        partitions.computeIfAbsent(partition, ignored -> new PartitionOffsets())
            .submitted(offset);
    }

    public synchronized void completed(TopicPartition partition, long offset) {
        PartitionOffsets offsets = partitions.get(partition);
        if (offsets != null) {
            offsets.completed(offset);
        }
    }

    public synchronized void cancel(TopicPartition partition, long offset) {
        PartitionOffsets offsets = partitions.get(partition);
        if (offsets != null) {
            offsets.cancel(offset);
        }
    }

    public synchronized Map<TopicPartition, OffsetAndMetadata> committableOffsets() {
        Map<TopicPartition, OffsetAndMetadata> committable = new HashMap<>();
        for (Map.Entry<TopicPartition, PartitionOffsets> entry : partitions.entrySet()) {
            Long nextOffset = entry.getValue().advance();
            if (nextOffset != null) {
                committable.put(entry.getKey(), new OffsetAndMetadata(nextOffset));
            }
        }
        return committable;
    }

    private static final class PartitionOffsets {
        private final TreeMap<Long, Boolean> offsets = new TreeMap<>();
        private Long nextCommitOffset;

        void submitted(long offset) {
            if (nextCommitOffset == null) {
                nextCommitOffset = offset;
            }
            if (nextCommitOffset != null && offset >= nextCommitOffset) {
                offsets.putIfAbsent(offset, false);
            }
        }

        void completed(long offset) {
            if (offsets.containsKey(offset)) {
                offsets.put(offset, true);
            }
        }

        void cancel(long offset) {
            offsets.remove(offset);
        }

        Long advance() {
            if (nextCommitOffset == null) {
                return null;
            }
            long cursor = nextCommitOffset;
            boolean advanced = false;
            while (Boolean.TRUE.equals(offsets.get(cursor))) {
                offsets.remove(cursor);
                cursor++;
                advanced = true;
            }
            if (!advanced) {
                return null;
            }
            nextCommitOffset = cursor;
            return cursor;
        }
    }
}
