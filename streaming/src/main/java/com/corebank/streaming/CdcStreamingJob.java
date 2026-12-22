package com.corebank.streaming;

import com.corebank.common.PiiCipher;
import com.corebank.common.PiiHash;
import com.corebank.common.SilverRow;
import com.corebank.common.SilverTable;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.jdbc.core.datastream.sink.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * Kafka (Debezium change events from Oracle) -> MySQL.
 *
 *   every event            -> bronze.cdc_raw
 *   cleaned rows           -> silver.*          rejected rows -> silver.rejected_records
 *   new transactions       -> gold.rt_channel_activity_1m, gold.rt_fraud_alerts
 *
 * Delivery is at-least-once and every write is a keyed upsert, so a replay after a failure changes nothing.
 */
public final class CdcStreamingJob {
    private CdcStreamingJob() {}

    public static void main(String[] args) throws Exception {
        PiiCipher.fromEnv(); // stop at submission if a key is missing
        PiiHash.fromEnv();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        List<String> topics = Arrays.stream(SilverTable.values()).map(t -> "corebank.CORE." + t.name()).toList();

        KafkaSource<CdcEvent> source = KafkaSource.<CdcEvent>builder()
                .setBootstrapServers(required("KAFKA_BOOTSTRAP"))
                .setTopics(topics)
                .setGroupId("corebank-flink")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new CdcEventDeserializer())
                .build();
        DataStream<CdcEvent> events = env.fromSource(source,
                WatermarkStrategy.<CdcEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                        .withTimestampAssigner((e, ts) -> e.tsMs)
                        .withIdleness(Duration.ofSeconds(15)),
                "oracle-cdc").uid("oracle-cdc");

        sink(events, "bronze",
                "INSERT INTO bronze.cdc_raw (topic, kafka_partition, kafka_offset, source_table, op, source_scn, payload) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?) AS n ON DUPLICATE KEY UPDATE topic = n.topic",
                (ps, e) -> {
                    ps.setString(1, e.topic);
                    ps.setInt(2, e.partition);
                    ps.setLong(3, e.offset);
                    ps.setString(4, e.table);
                    ps.setString(5, e.op);
                    ps.setLong(6, e.scn);
                    ps.setString(7, e.envelope);
                });

        SingleOutputStreamOperator<SilverRow> silver = events.process(new ToSilver()).uid("to-silver").name("to-silver");
        for (SilverTable t : SilverTable.values()) {
            String name = t.name();
            // Keyed so that successive versions of one row are written in order by one task.
            sink(silver.filter(r -> r.table.equals(name)).keyBy(r -> r.pk), "silver-" + name.toLowerCase(),
                    t.upsertSql(), SilverTable::bindUpsert);
        }
        sink(silver.getSideOutput(ToSilver.REJECTED), "rejected", SilverTable.REJECT_SQL, SilverTable::bindReject);

        DataStream<Txn> txns = silver.getSideOutput(ToSilver.NEW_TXNS);
        DataStream<FraudAlert> alerts = txns.keyBy(t -> t.accountId)
                .process(new FraudRules(new BigDecimal(optional("FRAUD_AMOUNT_LIMIT", "10000")),
                        Integer.parseInt(optional("FRAUD_MAX_PER_MINUTE", "5"))))
                .uid("fraud-rules").name("fraud-rules");
        sink(alerts, "fraud-alerts",
                "INSERT INTO gold.rt_fraud_alerts (txn_id, rule_name, account_id, amount, currency, detail) "
                        + "VALUES (?, ?, ?, ?, ?, ?) AS n ON DUPLICATE KEY UPDATE detail = n.detail",
                (ps, a) -> {
                    ps.setLong(1, a.txnId);
                    ps.setString(2, a.rule);
                    ps.setLong(3, a.accountId);
                    ps.setBigDecimal(4, a.amount);
                    ps.setString(5, a.currency);
                    ps.setString(6, a.detail);
                });

        DataStream<ChannelActivity> activity = txns
                .keyBy(t -> Tuple2.of(t.channel, t.currency), Types.TUPLE(Types.STRING, Types.STRING))
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .allowedLateness(Duration.ofMinutes(5))
                .trigger(new EarlyResultTrigger(3000))
                .aggregate(new ChannelActivity.Sum(), new ChannelActivity.Label())
                .uid("channel-activity").name("channel-activity");
        sink(activity.keyBy(a -> a.channel + a.currency), "channel-activity-sink",
                "INSERT INTO gold.rt_channel_activity_1m (window_start, channel, currency, txn_count, total_amount) "
                        + "VALUES (?, ?, ?, ?, ?) AS n ON DUPLICATE KEY UPDATE txn_count = n.txn_count, total_amount = n.total_amount",
                (ps, a) -> {
                    ps.setString(1, LocalDateTime.ofInstant(Instant.ofEpochMilli(a.windowStart), ZoneOffset.UTC).toString());
                    ps.setString(2, a.channel);
                    ps.setString(3, a.currency);
                    ps.setLong(4, a.count);
                    ps.setBigDecimal(5, a.total);
                });

        env.execute("corebank-cdc");
    }

    private static <T> void sink(DataStream<T> in, String name, String sql, JdbcStatementBuilder<T> bind) {
        in.sinkTo(JdbcSink.<T>builder()
                .withQueryStatement(sql, bind)
                .withExecutionOptions(JdbcExecutionOptions.builder()
                        .withBatchSize(500).withBatchIntervalMs(1000).withMaxRetries(5).build())
                .buildAtLeastOnce(new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(required("MYSQL_URL") + "/ops?rewriteBatchedStatements=true&connectionTimeZone=UTC&characterEncoding=UTF-8")
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(required("MYSQL_USER"))
                        .withPassword(required("MYSQL_PASSWORD"))
                        .build()))
                .uid(name + "-to-mysql").name(name + "-to-mysql");
    }

    private static String required(String name) {
        String v = System.getenv(name);
        if (v == null) throw new IllegalStateException("Environment variable " + name + " is not set");
        return v;
    }

    private static String optional(String name, String fallback) {
        return System.getenv().getOrDefault(name, fallback);
    }
}
