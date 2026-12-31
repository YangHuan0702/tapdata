package com.tapdata.run.stream;

import com.tapdata.run.model.FlowRecord;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import java.util.*;
import java.util.concurrent.ScheduledFuture;

/** Drain before forwarding a checkpoint barrier so committed source offsets never cover unwritten rows. */
final class FlushBuffer extends AbstractStreamOperator<List<FlowRecord>>
        implements OneInputStreamOperator<FlowRecord,List<FlowRecord>> {
    private final List<FlowRecord> pending = new ArrayList<>();
    private transient ScheduledFuture<?> timer;

    @Override
    public void processElement(StreamRecord<FlowRecord> row) {
        pending.add(row.getValue());
        if (pending.size()==1) {
            var clock = getProcessingTimeService();
            timer = clock.registerTimer(clock.getCurrentProcessingTime()+500, time -> flush());
        }
        if (pending.size() >= 64) flush();
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) { flush(); }

    @Override
    public void finish() throws Exception {
        flush();
        super.finish();
    }

    private void flush() {
        if (pending.isEmpty()) return;
        timer.cancel(false);
        output.collect(new StreamRecord<>(new ArrayList<>(pending)));
        pending.clear();
    }
}
