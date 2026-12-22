package com.corebank.common;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

/**
 * The bronze layer: append-only Iceberg tables, defined once for the Spark and Flink jobs.
 * Data and metadata are files under the warehouse; MySQL only holds the pointer to each table's current version,
 * which makes every commit atomic.
 */
public final class BronzeTables {
    public static final TableIdentifier BATCH_RAW = TableIdentifier.of("bronze", "batch_raw");
    public static final TableIdentifier CDC_RAW = TableIdentifier.of("bronze", "cdc_raw");

    private static final Schema BATCH_SCHEMA = new Schema(
            Types.NestedField.required(1, "batch_id", Types.StringType.get()),
            Types.NestedField.required(2, "source_table", Types.StringType.get()),
            Types.NestedField.required(3, "source_pk", Types.LongType.get()),
            Types.NestedField.required(4, "source_scn", Types.LongType.get(), "Oracle SCN the snapshot was read at"),
            Types.NestedField.required(5, "payload", Types.StringType.get(), "JSON"),
            Types.NestedField.required(6, "ingested_at", Types.TimestampType.withZone(), "Start of the batch run"));

    private static final Schema CDC_SCHEMA = new Schema(
            Types.NestedField.required(1, "topic", Types.StringType.get()),
            Types.NestedField.required(2, "kafka_partition", Types.IntegerType.get()),
            Types.NestedField.required(3, "kafka_offset", Types.LongType.get()),
            Types.NestedField.required(4, "source_table", Types.StringType.get()),
            Types.NestedField.required(5, "op", Types.StringType.get(),
                    "r snapshot, c insert, u update, d delete, ? unreadable"),
            Types.NestedField.required(6, "source_scn", Types.LongType.get(), "Oracle commit SCN"),
            Types.NestedField.required(7, "payload", Types.StringType.get(), "JSON"),
            Types.NestedField.required(8, "ingested_at", Types.TimestampType.withZone()));

    private BronzeTables() {}

    /** Connection settings. Serializable, because Flink opens the catalog again on its workers. */
    public record Config(String jdbcUrl, String user, String password, String warehouse) implements Serializable {
        public static Config fromEnv() {
            return new Config(env("MYSQL_URL") + "/iceberg_catalog", env("MYSQL_USER"), env("MYSQL_PASSWORD"),
                    env("ICEBERG_WAREHOUSE"));
        }

        /** Iceberg catalog properties, without the catalog class. */
        public Map<String, String> properties() {
            return Map.of("uri", jdbcUrl, "jdbc.user", user, "jdbc.password", password, "warehouse", warehouse);
        }

        @Override
        public String toString() {
            return "Config[" + jdbcUrl + ", " + warehouse + "]"; // no password in logs
        }

        private static String env(String name) {
            String v = System.getenv(name);
            if (v == null) throw new IllegalStateException("Environment variable " + name + " is not set");
            return v;
        }
    }

    /** @param hadoopConf an org.apache.hadoop.conf.Configuration */
    public static Catalog catalog(Config config, Object hadoopConf) {
        if (config.jdbcUrl().startsWith("jdbc:mysql:")) {
            try {
                Class.forName("com.mysql.cj.jdbc.Driver"); // not found by itself inside Spark's and Flink's class loaders
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException(e);
            }
        }
        return CatalogUtil.loadCatalog(JdbcCatalog.class.getName(), "lake", config.properties(), hadoopConf);
    }

    public static void createIfMissing(Catalog catalog) {
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("bronze"));
        } catch (AlreadyExistsException e) {
            // normal after the first run
        }
        create(catalog, BATCH_RAW, BATCH_SCHEMA, PartitionSpec.builderFor(BATCH_SCHEMA)
                .identity("source_table").day("ingested_at").build());
        // nextOffsets depends on source_table and kafka_partition being the first two partition fields.
        create(catalog, CDC_RAW, CDC_SCHEMA, PartitionSpec.builderFor(CDC_SCHEMA)
                .identity("source_table").identity("kafka_partition").day("ingested_at").build());
    }

    private static void create(Catalog catalog, TableIdentifier id, Schema schema, PartitionSpec spec) {
        if (catalog.tableExists(id)) return;
        try {
            catalog.createTable(id, schema, spec, Map.of(
                    // Each write covers few partitions, so shuffling rows by partition first would only slow it down.
                    TableProperties.WRITE_DISTRIBUTION_MODE, TableProperties.WRITE_DISTRIBUTION_MODE_NONE,
                    // The stream commits at every checkpoint; without this, old metadata files pile up.
                    TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true"));
        } catch (AlreadyExistsException e) {
            // the other job created it first
        }
    }

    public static String offsetKey(String sourceTable, int kafkaPartition) {
        return sourceTable + "/" + kafkaPartition;
    }

    /**
     * For each Kafka partition in bronze.cdc_raw, the first offset not stored yet. Everything below it is stored,
     * because a commit always holds all rows up to a checkpoint. Reads table metadata only, not the data.
     */
    public static Map<String, Long> nextOffsets(Table cdcRaw) {
        int offsetField = cdcRaw.schema().findField("kafka_offset").fieldId();
        Map<String, Long> next = new HashMap<>();
        try (CloseableIterable<FileScanTask> files = cdcRaw.newScan().includeColumnStats().planFiles()) {
            for (FileScanTask f : files) {
                StructLike partition = f.file().partition();
                long highest = Conversions.fromByteBuffer(Types.LongType.get(), f.file().upperBounds().get(offsetField));
                next.merge(offsetKey(partition.get(0, String.class), partition.get(1, Integer.class)), highest + 1, Math::max);
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return next;
    }
}
