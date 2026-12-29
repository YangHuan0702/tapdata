package com.tapdata.run.planner;

import tools.jackson.databind.JsonNode;
import com.tapdata.run.model.FlowNode;
import com.tapdata.run.model.FlowPlan;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class FlowPlanner {
    private FlowPlanner() {
    }

    public static FlowPlan plan(String flowId, JsonNode graph) {
        Map<String, JsonNode> nodes = new HashMap<>();
        graph.path("nodes").forEach(node -> {
            if (node.path("data").path("enabled").asBoolean(true))
                nodes.put(node.path("id").asText(), node.path("data"));
        });
        if (nodes.isEmpty()) throw new IllegalArgumentException("没有可执行节点");
        Map<String, Set<String>> parents = new HashMap<>();
        nodes.keySet().forEach(id -> parents.put(id, new HashSet<>()));
        graph.path("edges").forEach(edge -> {
            String source = edge.path("source").asText();
            String target = edge.path("target").asText();
            if (parents.containsKey(target) && parents.containsKey(source)) {
                parents.get(target).add(source);
            }
        });
        List<FlowNode> ordered = new ArrayList<>();
        Set<String> remaining = new HashSet<>(nodes.keySet());
        int order = 0;
        while (!remaining.isEmpty()) {
            List<String> ready = remaining.stream()
                    .filter(id -> remaining.stream().noneMatch(other -> parents.get(id).contains(other)))
                    .sorted(Comparator.naturalOrder()).toList();
            if (ready.isEmpty()) {
                throw new IllegalArgumentException("流程图存在循环连接");
            }
            for (String id : ready) {
                JsonNode node = nodes.get(id);
                ordered.add(new FlowNode(id, node.path("kind").asText(), node.path("category").asText(), order++, parents.get(id).stream().sorted().toList(), node.toString()));
                remaining.remove(id);
            }
        }
        return new FlowPlan(flowId, graph, ordered);
    }
}
