package com.corebank.streaming;

import static org.junit.jupiter.api.Assertions.*;

import com.corebank.common.BronzeTables;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.PartitionOffsetsRetriever;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BronzeSinkTest {
    private static final String TOPIC = "corebank.CORE.CUSTOMERS";
    @TempDir Path dir;

    private BronzeTables.Config config() {
        return new BronzeTables.Config("jdbc:sqlite:" + dir.resolve("catalog.db"), "", "", dir.resolve("warehouse").toUri().toString());
    }

    private static CdcEvent event(int partition, long offset) {
        CdcEvent e = new CdcEvent();
        e.topic = TOPIC;
        e.partition = partition;
        e.offset = offset;
        e.table = "CUSTOMERS";
        e.op = "c";
        e.scn = 100 + offset;
        e.row = "{}";
        e.envelope = "{\"offset\":" + offset + "}";
        return e;
    }

    /**
     * One job submission, without state from any earlier one. Reads offsets from..to of partition 0, and the same
     * times ten of partition 1 (gaps, as left by tombstones). Runs until all are in bronze, then is cancelled: like the
     * real job it never ends by itself, because rows only become visible at a checkpoint.
     */
    private void run(long from, long to, boolean crash) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.enableCheckpointing(200);
        env.getConfig().setRestartStrategy(RestartStrategies.fixedDelayRestart(2, 100));
        var source = new DataGeneratorSource<CdcEvent>(
                i -> i % 2 == 0 ? event(0, from + i / 2) : event(1, (from + i / 2) * 10),
                Long.MAX_VALUE, RateLimiterStrategy.perSecond(2000), TypeInformation.of(CdcEvent.class));
        FailOnce.failed = !crash;
        new BronzeSink(config()).append(env.fromSource(source, WatermarkStrategy.noWatermarks(), "events")
                .filter(e -> e.offset < (e.partition == 0 ? to : to * 10)).map(new FailOnce()));
        JobClient job = env.executeAsync();
        Map<String, Long> done = Map.of("CUSTOMERS/0", to, "CUSTOMERS/1", (to - 1) * 10 + 1);
        for (int i = 0; i < 300 && !BronzeTables.nextOffsets(table()).equals(done); i++) Thread.sleep(100);
        assertTrue(FailOnce.failed);
        Thread.sleep(500); // a repeated commit would show up now
        job.cancel().get();
    }

    private Table table() {
        return BronzeTables.catalog(config(), new Configuration()).loadTable(BronzeTables.CDC_RAW);
    }

    private List<Record> stored() throws Exception {
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table()).build()) {
            List<Record> out = new ArrayList<>();
            rows.forEach(r -> out.add(r.copy()));
            return out;
        }
    }

    private static List<Long> offsets(List<Record> rows, int partition) {
        return rows.stream().filter(r -> r.getField("kafka_partition").equals(partition))
                .map(r -> (Long) r.getField("kafka_offset")).sorted().toList();
    }

    @Test
    void replayByANewJobAddsOnlyWhatIsMissing() throws Exception {
        run(0, 50, false);
        assertEquals(100, stored().size());
        assertEquals(Map.of("CUSTOMERS/0", 50L, "CUSTOMERS/1", 491L), new BronzeSink(config()).nextOffsets);

        run(0, 60, false); // everything is read again

        List<Record> rows = stored();
        assertEquals(LongStream.range(0, 60).boxed().toList(), offsets(rows, 0));
        assertEquals(LongStream.range(0, 60).map(o -> o * 10).boxed().toList(), offsets(rows, 1));
        Record r = rows.stream().filter(x -> x.getField("kafka_offset").equals(7L)).findFirst().orElseThrow();
        assertEquals("{\"offset\":7}", r.getField("payload"));
        assertEquals(TOPIC, r.getField("topic"));
        assertEquals(107L, r.getField("source_scn"));
    }

    /** Fails once, after at least one checkpoint has been committed. */
    private static class FailOnce extends RichMapFunction<CdcEvent, CdcEvent> implements CheckpointListener {
        static volatile boolean failed;
        private transient volatile boolean checkpointed;
        private transient int since;

        @Override
        public CdcEvent map(CdcEvent e) {
            if (checkpointed && !failed && ++since > 20) {
                failed = true;
                throw new IllegalStateException("simulated crash");
            }
            return e;
        }

        @Override
        public void notifyCheckpointComplete(long id) {
            checkpointed = true;
        }
    }

    @Test
    void crashBetweenCheckpointsLosesAndRepeatsNothing() throws Exception {
        run(0, 2000, true);
        assertEquals(LongStream.range(0, 2000).boxed().toList(), offsets(stored(), 0));
        assertEquals(LongStream.range(0, 2000).map(o -> o * 10).boxed().toList(), offsets(stored(), 1));
    }

    @Test
    void startsFromBronzeWhenKafkaIsAhead() {
        TopicPartition ahead = new TopicPartition(TOPIC, 0);
        TopicPartition behind = new TopicPartition(TOPIC, 1);
        TopicPartition notInBronze = new TopicPartition(TOPIC, 2);
        TopicPartition notCommitted = new TopicPartition(TOPIC, 3);
        TopicPartition purged = new TopicPartition(TOPIC, 4);
        PartitionOffsetsRetriever kafka = new PartitionOffsetsRetriever() {
            @Override public Map<TopicPartition, Long> committedOffsets(Collection<TopicPartition> p) {
                return Map.of(ahead, 90L, behind, 20L, notInBronze, 70L, purged, 90L);
            }
            @Override public Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition> p) {
                return p.stream().collect(Collectors.toMap(x -> x, x -> x.equals(purged) ? 60L : 0L));
            }
            @Override public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> p) {
                throw new UnsupportedOperationException();
            }
            @Override public Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> t) {
                throw new UnsupportedOperationException();
            }
        };
        var start = new StartingOffsets(Map.of("CUSTOMERS/0", 50L, "CUSTOMERS/1", 50L, "CUSTOMERS/3", 50L, "CUSTOMERS/4", 50L))
                .getPartitionOffsets(List.of(ahead, behind, notInBronze, notCommitted, purged), kafka);
        assertEquals(Map.of(ahead, 50L, behind, 20L, notInBronze, 0L, notCommitted, 0L, purged, 60L), start);
    }
}
