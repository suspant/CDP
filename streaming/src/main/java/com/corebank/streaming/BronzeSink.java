package com.corebank.streaming;

import com.corebank.common.BronzeTables;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.IcebergSink;
import org.apache.iceberg.flink.util.FlinkCompatibilityUtil;

/**
 * Appends every change event to the Iceberg table bronze.cdc_raw, exactly once.
 *
 * Iceberg has no primary key to reject a repeat, so two mechanisms replace it:
 *   - within a job, files are committed together with a Flink checkpoint, so a restart never commits them twice
 *   - a job that starts without that state, or from an older savepoint, skips the offsets bronze already holds
 *
 * Do not stop the job with --drain: Iceberg's sink does not commit the rows after the last checkpoint then. A new job
 * started without the drained savepoint reads them again.
 */
final class BronzeSink {
    private final BronzeTables.Config config;
    private final Table table;
    /** First offset per Kafka partition that bronze did not hold when this job was submitted. */
    final HashMap<String, Long> nextOffsets;

    BronzeSink(BronzeTables.Config config) {
        this.config = config;
        Catalog catalog = BronzeTables.catalog(config, new Configuration());
        BronzeTables.createIfMissing(catalog);
        table = catalog.loadTable(BronzeTables.CDC_RAW);
        nextOffsets = new HashMap<>(BronzeTables.nextOffsets(table));
    }

    void append(DataStream<CdcEvent> events) {
        Map<String, Long> next = nextOffsets; // local, so the lambda does not capture this class
        RowType type = FlinkSchemaUtil.convert(table.schema());
        DataStream<RowData> rows = events
                .filter(e -> e.offset >= next.getOrDefault(BronzeTables.offsetKey(e.table, e.partition), 0L))
                .uid("bronze-new-only").name("bronze-new-only")
                .map(BronzeSink::toRow).returns(FlinkCompatibilityUtil.toTypeInfo(type))
                .uid("bronze-rows").name("bronze-rows");
        IcebergSink.forRowData(rows)
                .table(table)
                .tableLoader(TableLoader.fromCatalog(new Loader(config), BronzeTables.CDC_RAW))
                .uidSuffix("bronze-to-iceberg")
                .append();
    }

    /** In the column order of bronze.cdc_raw. */
    private static RowData toRow(CdcEvent e) {
        return GenericRowData.of(StringData.fromString(e.topic), e.partition, e.offset, StringData.fromString(e.table),
                StringData.fromString(e.op), e.scn, StringData.fromString(e.envelope),
                TimestampData.fromEpochMillis(System.currentTimeMillis()));
    }

    private record Loader(BronzeTables.Config config) implements CatalogLoader {
        @Override
        public Catalog loadCatalog() {
            return BronzeTables.catalog(config, new Configuration());
        }

        @Override
        public CatalogLoader clone() {
            return new Loader(config);
        }
    }
}
