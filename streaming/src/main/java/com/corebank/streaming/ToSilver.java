package com.corebank.streaming;

import com.corebank.common.SilverRow;
import com.corebank.common.SilverTable;
import java.math.BigDecimal;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Cleans each change. Valid rows go on; rejected rows and new transactions leave through side outputs. */
public class ToSilver extends ProcessFunction<CdcEvent, SilverRow> {
    static final OutputTag<SilverRow> REJECTED = new OutputTag<>("rejected") {};
    static final OutputTag<Txn> NEW_TXNS = new OutputTag<>("new-transactions") {};

    @Override
    public void processElement(CdcEvent e, Context ctx, Collector<SilverRow> out) {
        SilverTable table = SilverTable.valueOf(e.table);
        SilverRow row = table.toSilver(e.row, e.scn, "d".equals(e.op), "stream");
        if (!row.valid()) {
            // Unreadable messages have no key or SCN, so their Kafka position keeps them apart.
            if ("?".equals(e.op)) row.pk = e.partition + ":" + e.offset;
            ctx.output(REJECTED, row);
            return;
        }
        out.collect(row);
        // Only real inserts: the initial snapshot is history and must not raise alerts.
        if (table == SilverTable.TRANSACTIONS && "c".equals(e.op)) {
            Txn t = new Txn();
            t.txnId = Long.parseLong(value(table, row, "txn_id"));
            t.accountId = Long.parseLong(value(table, row, "account_id"));
            t.amount = new BigDecimal(value(table, row, "amount"));
            t.currency = value(table, row, "currency");
            t.channel = value(table, row, "channel");
            t.tsMs = e.tsMs;
            ctx.output(NEW_TXNS, t);
        }
    }

    private static String value(SilverTable t, SilverRow r, String column) {
        return r.values[t.columns.indexOf(column)];
    }
}
