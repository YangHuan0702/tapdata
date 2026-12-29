package com.tapdata.run.config;

import java.util.HashMap;
import java.util.Map;

public record RunOptions(String flowId, String databaseUrl, String databaseUsername, String databasePassword,
                         int parallelism) {
    public static RunOptions parse(String[] args) {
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
        String url = value(values, "db-url", "DB_URL", "jdbc:postgresql://124.222.172.18:5432/tapdata");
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
