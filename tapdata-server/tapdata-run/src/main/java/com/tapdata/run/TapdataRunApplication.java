package com.tapdata.run;

import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.FlowPlan;
import com.tapdata.run.operator.NodeOperator;
import com.tapdata.run.planner.FlowPlanner;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import com.tapdata.run.operator.MergeBatches;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class TapdataRunApplication {
    public static void main(String[] args) throws Exception {
        var options = RunOptions.parse(args);
        var repository = new FlowRepository(options);
        repository.progress("运行包已启动，正在读取发布版本 " + options.versionId());
        var plan = FlowPlanner.plan(options.flowId(), repository.loadGraph());
        repository.progress("已解析 " + plan.nodes().size() + " 个节点，正在构建 Flink 执行图");
        var environment = StreamExecutionEnvironment.getExecutionEnvironment();
        build(environment, options, plan);
        repository.progress("执行图已生成，正在启动 Flink 作业");
        environment.execute("tapdata-" + options.executionId());
    }

    static void build(StreamExecutionEnvironment environment, RunOptions options, FlowPlan plan) {
        environment.setParallelism(1);
        var batch = Types.LIST(Types.MAP(Types.STRING, Types.GENERIC(Object.class)));
        var outputs = new HashMap<String, DataStream<List<Map<String,Object>>>>();
        for (var node : plan.nodes()) {
            DataStream<List<Map<String,Object>>> input;
            if (node.parents().isEmpty()) {
                if (!"数据源".equals(node.category())) throw new IllegalArgumentException("节点缺少上游 " + node.id());
                input = environment.fromCollection(List.of(new ArrayList<Map<String,Object>>()), batch);
            } else {
                input = outputs.get(node.parents().get(0));
                for (int i = 1; i < node.parents().size(); i++) input = input.union(outputs.get(node.parents().get(i)));
            }
            if (node.parents().size() > 1) {
                input = input.flatMap(new MergeBatches(node.parents().size())).returns(batch)
                        .name("merge-" + node.id());
            }
            String name = node.kind() + "-" + node.id();
            var operator = new NodeOperator(options, node);
            if ("数据目标".equals(node.category())) {
                input.addSink(operator).name(name).uid(node.id());
            } else {
                outputs.put(node.id(), input.map(operator).returns(batch).name(name).uid(node.id()));
            }
        }
    }
}
