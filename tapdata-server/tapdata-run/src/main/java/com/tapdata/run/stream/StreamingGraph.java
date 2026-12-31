package com.tapdata.run.stream;

import com.tapdata.engine.StreamPolicy;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.*;
import com.tapdata.run.repository.FlowRepository;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import tools.jackson.databind.ObjectMapper;
import java.util.*;

public final class StreamingGraph {
    public static void build(StreamExecutionEnvironment env, RunOptions options, FlowPlan plan,
                             FlowRepository repo) throws Exception {
        StreamPolicy.validate(plan.graph());
        env.setParallelism(1);
        env.enableCheckpointing(30000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(10000);
        var outputs = new HashMap<String, DataStream<FlowRecord>>();
        for (FlowNode node : plan.nodes()) {
            if (node.category().equals("数据源")) {
                var config = new ObjectMapper().readTree(node.configuration());
                var source = Sources.create(env,options,node,repo.connection(config.path("connectionId").asText()));
                outputs.put(node.id(),source.flatMap(new StreamMetrics(options,node)).name("read-"+node.id()).uid("read-"+node.id()));
                continue;
            }
            var input = outputs.get(node.parents().get(0));
            for (int i=1;i<node.parents().size();i++) input=input.union(outputs.get(node.parents().get(i)));
            if (node.category().equals("数据目标")) {
                input.transform("buffer-"+node.id(),org.apache.flink.api.common.typeinfo.Types.LIST(org.apache.flink.api.common.typeinfo.TypeInformation.of(FlowRecord.class)),new FlushBuffer()).uid("buffer-"+node.id())
                        .addSink(new StreamSink(options,node)).name(node.kind()+"-"+node.id()).uid(node.id());
            } else {
                outputs.put(node.id(),input.flatMap(new StreamMetrics(options,node))
                        .name(node.kind()+"-"+node.id()).uid(node.id()));
            }
        }
    }
}
