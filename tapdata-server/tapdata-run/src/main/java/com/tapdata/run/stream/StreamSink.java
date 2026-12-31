package com.tapdata.run.stream;

import com.tapdata.engine.NodeEngine;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.*;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import tools.jackson.databind.ObjectMapper;
import java.util.*;

final class StreamSink extends RichSinkFunction<List<FlowRecord>>
        implements org.apache.flink.streaming.api.checkpoint.CheckpointedFunction {
    private final RunOptions options;
    private final FlowNode node;
    private transient JdbcTarget target;
    private transient FlowRepository repository;
    private transient long count, started, last, reported;
    private transient String label;

    StreamSink(RunOptions options, FlowNode node) {
        this.options = options;
        this.node = node;
    }

    public void open(OpenContext context) throws Exception {
        repository = new FlowRepository(options);
        var json = new ObjectMapper();
        var config = json.readTree(node.configuration());
        label = config.path("label").asText(node.id());
        var c = repository.connection(config.path("connectionId").asText());
        if (!c.kind().equals(node.kind())) throw new IllegalArgumentException("目标连接类型已改变");
        var db = new NodeEngine(json).open(c,30,false);
        try {
            target = new JdbcTarget(db,c.kind(),config.path("table").asText());
        } catch (Exception e) {
            db.close();
            throw e;
        }
        started = System.currentTimeMillis();
        repository.progress(label + " 已连接，等待实时数据");
    }

    public void invoke(List<FlowRecord> rows, Context context) throws Exception {
        try {
            target.write(rows);
            count += rows.size();
            long now = System.currentTimeMillis();
            if (now-last >= 15000) publish(now);
        } catch (Exception e) {
            repository.recordFailure(node.id(),e);
            throw e;
        }
    }

    public void initializeState(org.apache.flink.runtime.state.FunctionInitializationContext ctx) {}

    public void snapshotState(org.apache.flink.runtime.state.FunctionSnapshotContext ctx) throws Exception {
        if (count != reported) publish(System.currentTimeMillis());
    }

    private void publish(long now) throws Exception {
        repository.record(node.id(),Map.of("label",label,"role",node.category(),"inputs",count,
                    "outputs",count,"ms",now-started,"retries",getRuntimeContext().getAttemptNumber()),null);
        last = now;
        reported = count;
    }

    public void close() throws Exception { if (target != null) target.close(); }
}
