package com.tapdata.run;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Entry point used by the FlinkDeployment created by the server. */
public final class TapdataRunApplication {
    private static final ObjectMapper JSON = new ObjectMapper();

    private TapdataRunApplication() {
    }

    public static void main(String[] args) throws Exception {
        RunOptions options = RunOptions.parse(args);
        FlowRepository repository = new FlowRepository(options.databaseUrl(), options.databaseUsername(), options.databasePassword());
        JsonNode graph = repository.loadGraph(options.flowId());
        FlowPlan plan = FlowPlan.from(options.flowId(), graph);

        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(options.parallelism());
        DataStream<FlowRecord> records = environment.fromElements(new FlowRecord(options.flowId(), plan.graph().toString(), "source"));
        for (FlowNode node : plan.nodes()) {
            records = records.map(new NodeOperator(node.id(), node.kind(), node.category()));
        }
        records.name("tapdata-flow-" + options.flowId()).uid("tapdata-flow-" + options.flowId()).print();
        environment.execute("tapdata-flow-" + options.flowId());
    }

    record FlowRecord(String flowId, String payload, String nodeId) {
    }

    private static final class NodeOperator implements MapFunction<FlowRecord, FlowRecord> {
        private final String nodeId;
        private final String kind;
        private final String category;

        private NodeOperator(String nodeId, String kind, String category) {
            this.nodeId = nodeId;
            this.kind = kind;
            this.category = category;
        }

        @Override
        public FlowRecord map(FlowRecord input) {
            return new FlowRecord(input.flowId(), input.payload(), nodeId);
        }

        @Override
        public String toString() {
            return nodeId + ':' + category + ':' + kind;
        }
    }

    record RunOptions(String flowId, String databaseUrl, String databaseUsername, String databasePassword,
                      int parallelism) {
        static RunOptions parse(String[] args) {
            Map<String, String> values = new HashMap<>();
            for (int i = 0; i < args.length; i++) {
                if (!args[i].startsWith("--")) {
                    continue;
                }
                String key = args[i].substring(2);
                String value = i + 1 < args.length && !args[i + 1].startsWith("--") ? args[++i] : "true";
                values.put(key, value);
            }
            String flowId = required(values, "flow-id", "TAPDATA_FLOW_ID");
            String url = value(values, "db-url", "DB_URL", "jdbc:postgresql://localhost:5432/tapdata");
            String username = value(values, "db-username", "DB_USERNAME", "tapdata");
            String password = value(values, "db-password", "DB_PASSWORD", "tapdata");
            int parallelism = Integer.parseInt(value(values, "parallelism", "TAPDATA_PARALLELISM", "1"));
            return new RunOptions(flowId, url, username, password, parallelism);
        }

        private static String required(Map<String, String> values, String argument, String env) {
            String value = values.get(argument);
            if (value == null || value.isBlank()) {
                value = System.getenv(env);
            }
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException("缺少 --" + argument + " 或 " + env);
            }
            return value;
        }

        private static String value(Map<String, String> values, String argument, String env, String fallback) {
            String value = values.get(argument);
            if (value == null || value.isBlank()) {
                value = System.getenv(env);
            }
            return value == null || value.isBlank() ? fallback : value;
        }
    }

    private static final class FlowRepository {
        private final String url;
        private final String username;
        private final String password;

        private FlowRepository(String url, String username, String password) {
            this.url = url;
            this.username = username;
            this.password = password;
        }

        private JsonNode loadGraph(String flowId) throws Exception {
            try (Connection connection = DriverManager.getConnection(url, username, password);
                 PreparedStatement statement = connection.prepareStatement(
                         "SELECT graph_definition::text FROM flow WHERE id=? AND NOT archived")) {
                statement.setString(1, flowId);
                try (var result = statement.executeQuery()) {
                    if (!result.next()) {
                        throw new IllegalArgumentException("流程不存在或已归档: " + flowId);
                    }
                    return JSON.readTree(result.getString(1));
                }
            }
        }
    }

    record FlowNode(String id, String kind, String category, int order) {
    }

    record FlowPlan(String flowId, JsonNode graph, List<FlowNode> nodes) {
        static FlowPlan from(String flowId, JsonNode graph) {
            Map<String, JsonNode> nodes = new HashMap<>();
            graph.path("nodes").forEach(node -> nodes.put(node.path("id").asText(), node.path("data")));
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
                    ordered.add(new FlowNode(id, node.path("kind").asText(), node.path("category").asText(), order++));
                    remaining.remove(id);
                }
            }
            return new FlowPlan(flowId, graph, ordered);
        }
    }
}
