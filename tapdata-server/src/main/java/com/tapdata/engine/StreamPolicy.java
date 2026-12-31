package com.tapdata.engine;

import tools.jackson.databind.JsonNode;
import java.util.*;

public final class StreamPolicy {
    private StreamPolicy() {}

    public static void validate(JsonNode graph) {
        int sources = 0, targets = 0;
        Set<String> tables = new HashSet<>();
        String source = null;
        for (var node : graph.path("nodes")) {
            var data = node.path("data");
            if (!data.path("enabled").asBoolean(true)) continue;
            String kind = data.path("kind").asText();
            String table = data.path("table").asText("");
            String key = data.path("connectionId").asText() + "/" + table.substring(table.lastIndexOf('.') + 1);
            switch (data.path("category").asText()) {
                case "数据源" -> {
                    sources++;
                    source = key;
                    if (!Connectors.get(kind).info().streamSource() || table.isBlank()
                            || !data.path("query").asText("").isBlank())
                        throw new IllegalArgumentException("请选择支持实时读取的连接器和表或主题，不支持自定义 SQL");
                    boolean cursor = !data.path("increment").asText("").isBlank();
                    if (cursor != Connectors.get(kind).info().cursor())
                        throw new IllegalArgumentException("PostgreSQL 需指定唯一递增整数列，MySQL CDC 和 Kafka 请清空增量列");
                }
                case "数据目标" -> {
                    targets++;
                    if (!Connectors.get(kind).info().streamSink() || table.isBlank() || !tables.add(key))
                        throw new IllegalArgumentException("请选择支持实时写入的不同目标表");
                }
                case "数据处理" -> {
                    for (var rule : data.path("rules"))
                        if ("deduplicate".equals(rule.path("operation").asText()))
                            throw new IllegalArgumentException("实时模式按目标主键去重，请移除批内去重规则");
                }
                default -> throw new IllegalArgumentException("未知实时节点");
            }
        }
        if (sources != 1 || targets == 0 || tables.contains(source))
            throw new IllegalArgumentException("实时流程需要一个数据源和至少一个目标，禁止回写源表");
    }
}
