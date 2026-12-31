package com.tapdata.run;

import com.tapdata.run.config.RunOptions;
import com.tapdata.run.planner.FlowPlanner;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import static org.junit.jupiter.api.Assertions.*;

class FlowPlanTest {
    @Test void jdbcPipelineUsesBoundedCursorSource() throws Exception {
        var graph = new ObjectMapper().readTree("""
            {"nodes":[{"id":"in","data":{"category":"数据源","kind":"mysql"}},
                      {"id":"out","data":{"category":"数据目标","kind":"postgres"}}],
             "edges":[{"source":"in","target":"out"}]}
            """);
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            var plan = FlowPlanner.plan("f",graph);
            assertTrue(com.tapdata.run.operator.JdbcBatchSource.supports(plan));
            TapdataRunApplication.build(env,new RunOptions("f","v","x"),plan);
            assertTrue(env.getStreamGraph().getJobGraph().getNumberOfVertices()>0);
        }
    }
    @Test
    void buildsFlinkGraphWithFanInAndDisabledNode() throws Exception {
        var graph = new ObjectMapper().readTree("""
                {"nodes":[
                  {"id":"a","data":{"kind":"postgres","category":"数据源"}},
                  {"id":"b","data":{"kind":"mysql","category":"数据源"}},
                  {"id":"disabled","data":{"enabled":false}},
                  {"id":"c","data":{"kind":"transform","category":"数据处理"}},
                  {"id":"d","data":{"kind":"mysql","category":"数据目标"}}],
                 "edges":[{"source":"a","target":"c"},{"source":"b","target":"c"},
                          {"source":"disabled","target":"c"},{"source":"c","target":"d"}]}
                """);
        var plan = FlowPlanner.plan("f", graph);
        assertEquals(4, plan.nodes().size());
        assertEquals(2, plan.nodes().get(2).parents().size());
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            TapdataRunApplication.build(env, new RunOptions("f", "v", "x"), plan);
            var streamGraph = env.getStreamGraph();
            assertEquals(2, streamGraph.getSourceIDs().size());
            assertTrue(streamGraph.getStreamNodes().stream().anyMatch(n ->
                    n.getOperatorName().equals("merge-c") && n.getInEdges().size() == 2));
            assertTrue(streamGraph.getJobGraph().getNumberOfVertices() > 0);
        }
    }
}
