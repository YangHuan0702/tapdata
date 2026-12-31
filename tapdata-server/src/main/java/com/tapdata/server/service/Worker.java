package com.tapdata.server.service;

import java.io.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import com.tapdata.engine.Connection;
import com.tapdata.engine.Connectors;
import com.tapdata.engine.NodeEngine;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** Local preview, validation and connection checks only. */
@Service
public class Worker extends NodeEngine {
    private static final Logger log = LoggerFactory.getLogger(Worker.class);
    private final Semaphore slots = new Semaphore(6);

    public Worker(ObjectMapper mapper) { super(mapper); }

    public JsonNode call(String id, Map<String, Object> input) {
        if (!slots.tryAcquire()) return error("执行器繁忙，请重试");
        try {
            JsonNode request = mapper.valueToTree(input);
            Map<String, Object> report = new LinkedHashMap<>();
            report.put("metrics", new LinkedHashMap<String, Object>());
            Map<String, Object> result = execute(request, report);
            report.putAll(result);
            return mapper.valueToTree(report);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return error("执行已中止");
        } catch (Exception e) {
            log.error("Worker action failed, executionId={}", id, e);
            String reason = e instanceof IllegalArgumentException || e instanceof SQLException
                    ? String.valueOf(e.getMessage()) : e.getClass().getSimpleName();
            ObjectNode failure = mapper.createObjectNode();
            failure.put("error", reason == null || reason.isBlank() ? "执行失败" : reason.substring(0, Math.min(250, reason.length())));
            failure.put("trace", stackTrace(e));
            return failure;
        } finally {
            slots.release();
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> execute(JsonNode request, Map<String, Object> report) throws Exception {
        String action = request.path("action").asText();
        require(!"run".equals(action), "正式运行必须通过 Flink Operator 提交");
        if ("test".equals(action)) {
            Connection c = mapper.treeToValue(request.path("connection"), Connection.class);
            Connectors.get(c.kind()).test(this,c);
            return Map.of("message", "连接正常");
        }
        if ("metadata".equals(action)) {
            Connection c = mapper.treeToValue(request.path("connection"), Connection.class);
            return Map.of("tables", metadata(c));
        }
        JsonNode graph = request.path("graph");
        if ("format".equals(action)) return Map.of("sql", graph.path("query").asText());
        List<Connection> connections = mapper.convertValue(request.path("connections"), mapper.getTypeFactory().constructCollectionType(List.class, Connection.class));
        Map<String, Connection> configs = connections.stream().collect(Collectors.toMap(Connection::id, c -> c));
        List<JsonNode> graphNodes = new ArrayList<>();
        graph.path("nodes").forEach(n -> { if (n.path("data").path("enabled").asBoolean(true)) graphNodes.add(n); });
        Map<String, JsonNode> nodes = graphNodes.stream().collect(Collectors.toMap(n -> n.path("id").asText(), n -> n.path("data")));
        Map<String, Set<String>> parents = new LinkedHashMap<>(), children = new LinkedHashMap<>();
        nodes.keySet().forEach(k -> { parents.put(k, new LinkedHashSet<>()); children.put(k, new LinkedHashSet<>()); });
        graph.path("edges").forEach(e -> { String a=e.path("source").asText(), b=e.path("target").asText(); if (nodes.containsKey(a)&&nodes.containsKey(b)){parents.get(b).add(a);children.get(a).add(b);} });
        List<String> order = topological(nodes.keySet(), parents);
        String focus = request.path("focus").asText("");
        if (!focus.isBlank()) {
            require("preview".equals(action) && nodes.containsKey(focus), "请选择已启用的节点");
            Set<String> required = new HashSet<>(); required.add(focus);
            for (int i=order.size()-1;i>=0;i--) if (required.contains(order.get(i))) required.addAll(parents.get(order.get(i)));
            order.removeIf(k -> !required.contains(k));
        }
        require(!order.isEmpty(), "没有可执行节点");
        Map<String,List<Map<String,Object>>> outputs = new HashMap<>();
        Map<String,Object> metrics = (Map<String,Object>) report.get("metrics");
        Map<String,Object> cursors = request.path("cursors").isObject() ? mapper.convertValue(request.path("cursors"), Map.class) : new HashMap<>();
        for (String key : order) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
            JsonNode node = nodes.get(key); String role=node.path("category").asText(), kind=node.path("kind").asText();
            String label=node.path("label").asText(); long start=System.nanoTime();
            require(!label.isBlank() && node.path("batch").asInt(1000)>=1 && node.path("batch").asInt(1000)<=MAX_ROWS, "名称或批次大小无效");
            require(("数据源".equals(role)) == parents.get(key).isEmpty(), "请检查上游连接");
            if (focus.isBlank()) require(("数据目标".equals(role)) == children.get(key).isEmpty(), "请检查下游连接");
            Connection c = configs.get(node.path("connectionId").asText());
            List<Map<String,Object>> inputs = parents.get(key).stream().sorted().flatMap(p -> outputs.getOrDefault(p,List.of()).stream()).collect(Collectors.toCollection(ArrayList::new));
            List<Map<String,Object>> rows;
            if ("plan".equals(action)) {
                if ("数据处理".equals(role)) {
                    require(node.path("rules").isArray() && !node.path("rules").isEmpty(), "请添加处理规则");
                } else {
                    require(c != null && c.kind().equals(kind), "请检查数据连接");
                    Connectors.get(kind);
                }
                continue;
            }
            if ("数据源".equals(role)) {
                require(c != null, "请检查数据连接");
                rows=read(c,node, 50, cursors.get(key));
                if (node.hasNonNull("increment") && !node.path("increment").asText().isBlank()) {
                    require(Connectors.get(kind).incremental(), "增量模式仅适用于数据库");
                    String field=node.path("increment").asText(); Set<Object> seen=new HashSet<>();
                    require(rows.stream().allMatch(r -> r.get(field) instanceof Integer || r.get(field) instanceof Long) && rows.stream().map(r->r.get(field)).allMatch(seen::add), "增量字段需为唯一且非空的递增整数");
                    if (!rows.isEmpty()) cursors.put(key, rows.get(Math.min(rows.size(),node.path("batch").asInt(1000))-1).get(field));
                }
            } else if ("数据处理".equals(role)) {
                rows=transform(node, inputs);
            } else {
                rows=inputs; c=configs.get(node.path("connectionId").asText()); require(c != null, "请检查数据连接");
                if ("validate".equals(action)) validateTarget(c,node,rows);
            }
            require(rows.size()<=MAX_ROWS, "单批超过 10 万行，请缩小读取范围"); outputs.put(key,rows);
            metrics.put(key, Map.of("label",label,"role",role,"retries",0,"inputs",inputs.size(),"outputs",rows.size(),"ms",(System.nanoTime()-start)/1_000_000.0));
            if ("preview".equals(action) && (key.equals(focus)||children.get(key).isEmpty())) { report.put("before",inputs.stream().limit(50).toList()); report.put("after",rows.stream().limit(50).toList()); }
        }
        if (!cursors.isEmpty()) report.put("cursors",cursors);
        return Map.of("message", "检查通过");
    }

    private List<String> topological(Set<String> keys, Map<String,Set<String>> parents) {
        List<String> out=new ArrayList<>(); Map<String,Set<String>> p=new HashMap<>(); keys.forEach(k->p.put(k,new HashSet<>(parents.get(k))));
        while(!p.isEmpty()){ List<String> ready=p.entrySet().stream().filter(e->e.getValue().isEmpty()).map(Map.Entry::getKey).sorted().toList(); require(!ready.isEmpty(),"流程图存在循环连接"); out.addAll(ready); ready.forEach(p::remove); p.values().forEach(v->v.removeAll(ready)); }
        return out;
    }

    private JsonNode error(String reason){ObjectNode n=mapper.createObjectNode();n.put("error",reason);return n;}
    private String stackTrace(Throwable error) {
        StringWriter output = new StringWriter();
        error.printStackTrace(new PrintWriter(output));
        String trace = output.toString();
        return trace.length() <= 20000 ? trace : trace.substring(0, 20000) + "\n... 堆栈已截断";
    }
}
