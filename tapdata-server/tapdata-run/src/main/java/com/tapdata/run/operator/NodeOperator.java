package com.tapdata.run.operator;

import com.tapdata.engine.NodeEngine;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.FlowNode;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.api.common.functions.MapFunction;

import tools.jackson.databind.ObjectMapper;

import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import java.util.List;
import java.util.Map;

/** Each bounded upstream emits exactly one batch, including an empty source. */
public final class NodeOperator implements MapFunction<List<Map<String,Object>>, List<Map<String,Object>>>,
        SinkFunction<List<Map<String,Object>>> {
    private final RunOptions options;
    private final FlowNode node;

    public NodeOperator(RunOptions options, FlowNode node) {
        this.options = options;
        this.node = node;
    }

    @Override
    public void invoke(List<Map<String,Object>> input, Context context) throws Exception {
        map(input);
    }

    @Override
    public List<Map<String,Object>> map(List<Map<String,Object>> input) throws Exception {
        var repository = new FlowRepository(options);
        try {
            return execute(input, repository);
        } catch (Exception failure) {
            repository.recordFailure(node.id(), failure);
            throw failure;
        }
    }

    private List<Map<String,Object>> execute(List<Map<String,Object>> input,
                         FlowRepository repository) throws Exception {
        if (input.size() > 100_000) throw new IllegalArgumentException("单批超过 10 万行");
        var json = new ObjectMapper();
        var data = json.readTree(node.configuration());
        String label = node.category() + " · " + data.path("label").asText(node.id()).replaceAll("[\\r\\n]", " ");
        repository.progress(label + " 开始，输入 " + input.size() + " 行");
        var engine = new NodeEngine(json);
        long start = System.nanoTime();
        String connectionId = data.path("connectionId").asText();
        Object cursor = null;
        List<Map<String,Object>> rows;
        switch (node.category()) {
            case "数据源" -> {
                String increment = data.path("increment").asText("");
                if (!increment.isBlank()) cursor = repository.cursor(node.id());
                rows = engine.source(repository.connection(connectionId), data, cursor);
                if (!increment.isBlank() && !rows.isEmpty()) cursor = rows.get(rows.size() - 1).get(increment);
            }
            case "数据处理" -> rows = engine.transform(data, input);
            case "数据目标" -> {
                var target = repository.connection(connectionId);
                engine.validateTarget(target, data, input);
                repository.progress(label + " 校验通过，正在写入 " + input.size() + " 行");
                engine.write(target, data, input);
                rows = input;
            }
            default -> throw new IllegalArgumentException("未知节点类型 " + node.category());
        }
        // The execution_event_change trigger emits one completion event from these metrics.
        repository.record(node.id(), Map.of("label", data.path("label").asText().isBlank() ? node.id() : data.path("label").asText(), "role", node.category(),
                "inputs", input.size(), "outputs", rows.size(), "retries", 0,
                "ms", (System.nanoTime() - start) / 1_000_000.0), cursor);
        System.out.printf("executionId=%s nodeId=%s 完成，输出 %d 行%n", options.executionId(), node.id(), rows.size());
        return rows;
    }
}
