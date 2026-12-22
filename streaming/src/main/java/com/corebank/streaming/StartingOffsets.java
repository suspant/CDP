package com.corebank.streaming;

import com.corebank.common.BronzeTables;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

/**
 * Where to read Kafka from when there is no Flink state: the committed offset, or earlier if bronze is behind it.
 *
 * Flink commits offsets to Kafka and files to Iceberg at the end of the same checkpoint, but not in one step. If the
 * job is lost between the two, the committed offset is already past events that never reached bronze.
 */
class StartingOffsets implements OffsetsInitializer {
    private final HashMap<String, Long> bronzeNext;

    StartingOffsets(Map<String, Long> bronzeNext) {
        this.bronzeNext = new HashMap<>(bronzeNext);
    }

    @Override
    public Map<TopicPartition, Long> getPartitionOffsets(Collection<TopicPartition> partitions, PartitionOffsetsRetriever kafka) {
        Map<TopicPartition, Long> committed = kafka.committedOffsets(partitions);
        Map<TopicPartition, Long> beginning = kafka.beginningOffsets(partitions);
        Map<TopicPartition, Long> start = new HashMap<>();
        for (TopicPartition p : partitions) {
            long first = beginning.get(p);
            Long next = bronzeNext.get(BronzeTables.offsetKey(CdcEvent.tableOf(p.topic()), p.partition()));
            Long done = committed.get(p);
            start.put(p, next == null || done == null ? first : Math.max(first, Math.min(next, done)));
        }
        return start;
    }

    @Override
    public OffsetResetStrategy getAutoOffsetResetStrategy() {
        return OffsetResetStrategy.EARLIEST;
    }
}
