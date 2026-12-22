package com.corebank.streaming;

import java.math.BigDecimal;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Transactions per channel and currency in one minute. */
public class ChannelActivity {
    public long windowStart;
    public String channel;
    public String currency;
    public long count;
    public BigDecimal total;

    public static class Sum implements AggregateFunction<Txn, Tuple2<Long, BigDecimal>, Tuple2<Long, BigDecimal>> {
        @Override public Tuple2<Long, BigDecimal> createAccumulator() { return Tuple2.of(0L, BigDecimal.ZERO); }
        @Override public Tuple2<Long, BigDecimal> add(Txn t, Tuple2<Long, BigDecimal> a) { return Tuple2.of(a.f0 + 1, a.f1.add(t.amount)); }
        @Override public Tuple2<Long, BigDecimal> getResult(Tuple2<Long, BigDecimal> a) { return a; }
        @Override public Tuple2<Long, BigDecimal> merge(Tuple2<Long, BigDecimal> a, Tuple2<Long, BigDecimal> b) { return Tuple2.of(a.f0 + b.f0, a.f1.add(b.f1)); }
    }

    public static class Label extends ProcessWindowFunction<Tuple2<Long, BigDecimal>, ChannelActivity, Tuple2<String, String>, TimeWindow> {
        @Override
        public void process(Tuple2<String, String> key, Context ctx, Iterable<Tuple2<Long, BigDecimal>> in, Collector<ChannelActivity> out) {
            Tuple2<Long, BigDecimal> sum = in.iterator().next();
            ChannelActivity a = new ChannelActivity();
            a.windowStart = ctx.window().getStart();
            a.channel = key.f0;
            a.currency = key.f1;
            a.count = sum.f0;
            a.total = sum.f1;
            out.collect(a);
        }
    }
}
