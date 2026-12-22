package com.corebank.streaming;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

/**
 * Publishes a window's running total a few seconds after new data arrives, and again when the window closes.
 * Without this, the last minute before a quiet period would stay invisible until the next transaction.
 */
public class EarlyResultTrigger extends Trigger<Object, TimeWindow> {
    private final long delayMs;
    private final ValueStateDescriptor<Long> pending = new ValueStateDescriptor<>("pending", Types.LONG);

    public EarlyResultTrigger(long delayMs) {
        this.delayMs = delayMs;
    }

    @Override
    public TriggerResult onElement(Object e, long ts, TimeWindow w, TriggerContext ctx) throws Exception {
        if (w.maxTimestamp() > ctx.getCurrentWatermark()) ctx.registerEventTimeTimer(w.maxTimestamp());
        ValueState<Long> timer = ctx.getPartitionedState(pending);
        if (timer.value() == null) {
            long at = ctx.getCurrentProcessingTime() + delayMs;
            ctx.registerProcessingTimeTimer(at);
            timer.update(at);
        }
        return TriggerResult.CONTINUE;
    }

    @Override
    public TriggerResult onProcessingTime(long time, TimeWindow w, TriggerContext ctx) throws Exception {
        ctx.getPartitionedState(pending).clear();
        return TriggerResult.FIRE;
    }

    @Override
    public TriggerResult onEventTime(long time, TimeWindow w, TriggerContext ctx) {
        return time == w.maxTimestamp() ? TriggerResult.FIRE : TriggerResult.CONTINUE;
    }

    @Override
    public void clear(TimeWindow w, TriggerContext ctx) throws Exception {
        ctx.deleteEventTimeTimer(w.maxTimestamp());
        ValueState<Long> timer = ctx.getPartitionedState(pending);
        if (timer.value() != null) ctx.deleteProcessingTimeTimer(timer.value());
        timer.clear();
    }
}
