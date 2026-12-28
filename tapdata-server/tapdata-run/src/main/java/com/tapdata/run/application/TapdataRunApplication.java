package com.tapdata.run.application;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.FlowNode;
import com.tapdata.run.model.FlowPlan;
import com.tapdata.run.model.FlowRecord;
import com.tapdata.run.operator.NodeOperator;
import com.tapdata.run.planner.FlowPlanner;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class TapdataRunApplication {
    private static final ObjectMapper JSON = new ObjectMapper();

    private TapdataRunApplication() {
    }

    public static void main(String[] args) throws Exception {
        RunOptions options = RunOptions.parse(args);
        JsonNode graph = new FlowRepository(JSON, options.databaseUrl(), options.databaseUsername(), options.databasePassword())
                .loadGraph(options.flowId());
        FlowPlan plan = FlowPlanner.plan(options.flowId(), graph);

        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(options.parallelism());
        DataStream<FlowRecord> records = environment.fromElements(
                new FlowRecord(options.flowId(), plan.graph().toString(), "source"));
        for (FlowNode node : plan.nodes()) {
            records = records.map(new NodeOperator(node.id())).name(node.id()).uid(node.id());
        }
        records.print();
        environment.execute("tapdata-flow-" + options.flowId());
    }
}
