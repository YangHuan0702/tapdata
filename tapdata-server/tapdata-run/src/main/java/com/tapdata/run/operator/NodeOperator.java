package com.tapdata.run.operator;

import com.tapdata.run.model.FlowRecord;
import org.apache.flink.api.common.functions.MapFunction;

public final class NodeOperator implements MapFunction<FlowRecord, FlowRecord> {
    private final String nodeId;

    public NodeOperator(String nodeId) {
        this.nodeId = nodeId;
    }

    @Override
    public FlowRecord map(FlowRecord input) {
        return new FlowRecord(input.flowId(), input.payload(), nodeId);
    }
}
