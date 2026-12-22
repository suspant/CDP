package com.corebank.streaming;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Keyed by account. Two rules: one large amount, or many transactions within a minute. */
public class FraudRules extends KeyedProcessFunction<Long, Txn, FraudAlert> {
    static final long WINDOW_MS = 60_000;

    private final BigDecimal amountLimit;
    private final int maxPerMinute;
    private transient ListState<Long> recent;

    /** @param amountLimit applied to the raw amount in any currency */
    public FraudRules(BigDecimal amountLimit, int maxPerMinute) {
        this.amountLimit = amountLimit;
        this.maxPerMinute = maxPerMinute;
    }

    @Override
    public void open(OpenContext ctx) {
        recent = getRuntimeContext().getListState(new ListStateDescriptor<>("recent", Long.class));
    }

    @Override
    public void processElement(Txn t, Context ctx, Collector<FraudAlert> out) throws Exception {
        if (t.amount.compareTo(amountLimit) >= 0) {
            out.collect(FraudAlert.of(t, "HIGH_AMOUNT", "Amount is at or above " + amountLimit.toPlainString()));
        }
        List<Long> kept = newerThan(t.tsMs - WINDOW_MS);
        kept.add(t.tsMs);
        recent.update(kept);
        if (kept.size() > maxPerMinute) {
            out.collect(FraudAlert.of(t, "HIGH_VELOCITY", kept.size() + " transactions within 60 seconds"));
        }
        ctx.timerService().registerEventTimeTimer(t.tsMs + WINDOW_MS);
    }

    /** Frees the state of accounts that have gone quiet. */
    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<FraudAlert> out) throws Exception {
        List<Long> kept = newerThan(ts - WINDOW_MS);
        if (kept.isEmpty()) recent.clear();
        else recent.update(kept);
    }

    private List<Long> newerThan(long cutoff) throws Exception {
        List<Long> kept = new ArrayList<>();
        for (Long x : recent.get()) if (x > cutoff) kept.add(x);
        return kept;
    }
}
