package com.tapdata.run.config;

import java.io.Serializable;
import java.util.HashMap;

public record RunOptions(String flowId, String versionId, String executionId, boolean streaming, int parallelism) implements Serializable {
    public RunOptions(String flowId,String versionId,String executionId,boolean streaming) {
        this(flowId,versionId,executionId,streaming,1);
    }
    public RunOptions(String flowId,String versionId,String executionId) { this(flowId,versionId,executionId,false); }
    public static RunOptions parse(String[] args) {
        var values = new HashMap<String, String>();
        for (int i = 0; i + 1 < args.length; i += 2) values.put(args[i], args[i + 1]);
        for (String key : new String[]{"--flow-id", "--version-id", "--execution-id"}) {
            if (values.getOrDefault(key, "").isBlank()) throw new IllegalArgumentException("缺少 " + key);
        }
        return new RunOptions(values.get("--flow-id"), values.get("--version-id"), values.get("--execution-id"), "STREAMING".equals(values.get("--mode")),Integer.parseInt(values.getOrDefault("--parallelism","1")));
    }
}
