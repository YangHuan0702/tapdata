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

/** Bounded operator. JDBC chunks share a transaction until Flink signals end of input. */
public final class NodeOperator extends org.apache.flink.api.common.functions.AbstractRichFunction implements MapFunction<List<Map<String,Object>>, List<Map<String,Object>>>,
        SinkFunction<List<Map<String,Object>>> {
    private final RunOptions options;
    private final FlowNode node;
    private transient FlowRepository repo;
    private transient com.tapdata.engine.Connection target;
    private transient long inputs, outputs, lastReport;
    private transient double elapsed;
    private transient Map<String,Object> latest;
    private transient boolean dirty;
    private transient java.sql.Connection db;
    private transient Map<String,Integer> types;
    private transient String table;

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
        if (repo == null) repo = new FlowRepository(options);
        var repository = repo;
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
        if (latest == null) repository.progress(label + " 开始，输入 " + input.size() + " 行");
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
                if (target == null) {
                    target = repository.connection(connectionId);
                    engine.validateTarget(target, data, input);
                    repository.progress(label + " 校验通过，正在写入");
                }
                if (java.util.Set.of("mysql","mariadb","postgres").contains(target.kind())) {
                    if (db == null) {
                        table = engine.identifier(data.path("table").asText(),target.kind());
                        db = engine.open(target,30,false);
                        db.setAutoCommit(false);
                        types = engine.targetColumnTypes(db,table);
                    }
                    if (!input.isEmpty()) {
                        var fields = new java.util.ArrayList<>(input.get(0).keySet());
                        String columns = fields.stream().map(f -> engine.identifier(f,target.kind()))
                                .collect(java.util.stream.Collectors.joining(","));
                        String params = String.join(",",java.util.Collections.nCopies(fields.size(),"?"));
                        NodeEngine.writeBatch(db,"INSERT INTO "+table+" ("+columns+") VALUES ("+params+")",
                                fields,types,input,false);
                    }
                } else engine.write(target, data, input);
                rows = input;
            }
            default -> throw new IllegalArgumentException("未知节点类型 " + node.category());
        }
        inputs += input.size();
        outputs += rows.size();
        elapsed += (System.nanoTime()-start)/1_000_000.0;
        latest = Map.of("label", data.path("label").asText(node.id()), "role",node.category(),
                "inputs",inputs,"outputs",outputs,"retries",0,"ms",elapsed);
        dirty = true;
        if (db == null && (cursor != null || System.currentTimeMillis()-lastReport >= 15000)) {
            repository.record(node.id(),latest,cursor);
            lastReport = System.currentTimeMillis();
            dirty = false;
        }
        return rows;
    }

    @Override
    public void finish() throws Exception {
        if (db == null) return;
        db.commit();
        db.close();
        db=null;
        repo.record(node.id(),latest,null);
        dirty=false;
    }

    @Override
    public void close() throws Exception {
        if (db != null) {
            try { db.rollback(); } finally { db.close(); }
            return;
        }
        if (dirty) repo.record(node.id(),latest,null);
    }
}
