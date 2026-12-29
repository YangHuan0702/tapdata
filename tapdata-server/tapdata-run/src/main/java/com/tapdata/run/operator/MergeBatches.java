package com.tapdata.run.operator;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** One bounded batch per upstream, with parallelism fixed to one. */
public final class MergeBatches implements FlatMapFunction<List<Map<String,Object>>, List<Map<String,Object>>> {
    private final int expected;
    private int received;
    private final List<Map<String,Object>> rows = new ArrayList<>();

    public MergeBatches(int expected) {
        this.expected = expected;
    }

    @Override
    public void flatMap(List<Map<String,Object>> input, Collector<List<Map<String,Object>>> out) {
        if (rows.size() + input.size() > 100_000) throw new IllegalArgumentException("单批超过 10 万行");
        rows.addAll(input);
        if (++received == expected) out.collect(rows);
    }
}
