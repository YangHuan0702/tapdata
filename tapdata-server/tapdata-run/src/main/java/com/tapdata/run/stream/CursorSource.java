package com.tapdata.run.stream;

import com.tapdata.engine.NodeEngine;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.*;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.api.common.state.*;
import org.apache.flink.runtime.state.*;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import tools.jackson.databind.ObjectMapper;

final class CursorSource extends RichSourceFunction<FlowRecord> implements CheckpointedFunction {
    private final RunOptions options;
    private final FlowNode node;
    private volatile boolean running = true;
    private transient ListState<Long> state;
    private Long cursor;

    CursorSource(RunOptions options, FlowNode node) {
        this.options = options;
        this.node = node;
    }

    public void initializeState(FunctionInitializationContext context) throws Exception {
        state = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("cursor", Long.class));
        for (Long saved : state.get()) cursor = saved;
    }

    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        state.clear();
        if (cursor != null) state.add(cursor);
    }

    public void run(SourceContext<FlowRecord> ctx) throws Exception {
        var json = new ObjectMapper();
        var config = (tools.jackson.databind.node.ObjectNode)json.readTree(node.configuration());
        int size = Math.min(128, config.path("batch").asInt(100));
        config.put("batch",size);
        String field = config.path("increment").asText();
        var engine = new NodeEngine(json);
        var connection = new FlowRepository(options).connection(config.path("connectionId").asText());
        while (running) {
            var rows = engine.source(connection,config,cursor);
            for (var row : rows) {
                if (!running) return;
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect(new FlowRecord(null,row));
                    cursor = ((Number)row.get(field)).longValue();
                }
            }
            if (rows.size() < size) Thread.sleep(2000);
        }
    }

    public void cancel() { running = false; }
}
