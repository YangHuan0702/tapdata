package com.tapdata.run.stream;

import com.tapdata.engine.NodeEngine;
import com.tapdata.run.model.FlowRecord;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.util.*;

final class RecordTransform implements FlatMapFunction<FlowRecord, FlowRecord> {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final NodeEngine ENGINE = new NodeEngine(JSON);
    private final String configuration;
    private transient JsonNode config;

    RecordTransform(String configuration) { this.configuration = configuration; }

    private Map<String,Object> apply(Map<String,Object> row) throws Exception {
        if (row == null) return null;
        if (config == null) config = JSON.readTree(configuration);
        return ENGINE.transform(config, List.of(row)).stream().findFirst().orElse(null);
    }

    public void flatMap(FlowRecord record, Collector<FlowRecord> out) throws Exception {
        var result = applyRecord(record);
        if (result != null) out.collect(result);
    }

    FlowRecord applyRecord(FlowRecord record) throws Exception {
        var before = apply(record.before);
        var after = apply(record.after);
        return before == null && after == null ? null : new FlowRecord(before,after);
    }
}
