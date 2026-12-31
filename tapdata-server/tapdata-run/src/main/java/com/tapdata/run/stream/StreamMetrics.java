package com.tapdata.run.stream;

import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.*;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;
import tools.jackson.databind.ObjectMapper;
import java.util.Map;

/** Metrics are local to this attempt. Publish changes on checkpoints, including a quiet tail. */
final class StreamMetrics extends RichFlatMapFunction<FlowRecord,FlowRecord>
        implements org.apache.flink.streaming.api.checkpoint.CheckpointedFunction, org.apache.flink.api.common.state.CheckpointListener {
    private final RunOptions options;
    private final FlowNode node;
    private final RecordTransform transform;
    private transient FlowRepository repository;
    private transient long inputs,outputs,reported,started;
    private transient String label;

    StreamMetrics(RunOptions options, FlowNode node) {
        this.options = options;
        this.node = node;
        transform = node.category().equals("数据处理") ? new RecordTransform(node.configuration()) : null;
    }

    public void open(OpenContext context) {
        repository = new FlowRepository(options);
        started = System.currentTimeMillis();
        label = new ObjectMapper().readTree(node.configuration()).path("label").asText(node.id());
        repository.progress(label+" 已启动，持续接收变更");
    }

    public void flatMap(FlowRecord record, Collector<FlowRecord> out) throws Exception {
        inputs++;
        if (transform != null) {
            record = transform.applyRecord(record);
            if (record == null) return;
        }
        outputs++;
        out.collect(record);
    }

    public void notifyCheckpointComplete(long id) throws Exception {
        if (transform == null) repository.checkpoint(id);
    }

    public void initializeState(org.apache.flink.runtime.state.FunctionInitializationContext ctx) {}

    public void snapshotState(org.apache.flink.runtime.state.FunctionSnapshotContext ctx) throws Exception {
        if (inputs == reported) return;
        boolean sent = repository.streamMetrics(node.id(),Map.of("label",label,"role",node.category(),"inputs",transform==null ? 0 : inputs,
                "outputs",outputs,"ms",System.currentTimeMillis()-started,"retries",getRuntimeContext().getAttemptNumber()));
        if (sent) reported=inputs;
    }
}
