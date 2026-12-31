package com.tapdata.run.stream;

import com.tapdata.engine.Connection;
import com.tapdata.engine.StreamPolicy;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import java.util.*;
import java.sql.DriverManager;

import static org.junit.jupiter.api.Assertions.*;

class StreamTest implements java.io.Serializable {
    @Test void timerFlushesSparseData() throws Exception {
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            env.setParallelism(1);
            env.getConfig().disableClosureCleaner();
            var input = env.addSource(new org.apache.flink.streaming.api.functions.source.SourceFunction<FlowRecord>() {
                public void run(SourceContext<FlowRecord> ctx) throws Exception {
                    ctx.collect(Sources.parse("{\"id\":1}"));
                    Thread.sleep(1600);
                }
                public void cancel() {}
            });
            var rows = input.transform("buffer",org.apache.flink.api.common.typeinfo.Types.LIST(org.apache.flink.api.common.typeinfo.TypeInformation.of(FlowRecord.class)),new FlushBuffer()).map(List::size).executeAndCollect(1);
            assertEquals(List.of(1),rows);
        }
    }
    @Test void connectorsProduceCheckpointedJobGraphs() throws Exception {
        for (var kind : List.of("mysql","kafka","postgres")) {
            try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
                env.setParallelism(1);
                env.enableCheckpointing(30000);
                var c = new Connection("c","name",kind,"localhost",3306,"shop","tester","test",null,null,null,null);
                var options = new RunOptions("flow","version","exec",true,kind.equals("kafka") ? 3 : 1);
                var node = new FlowNode("n",kind,"数据源",0,List.of(),"{\"table\":\"orders\"}");
                var source=Sources.create(env,options,node,c);
                assertEquals(options.parallelism(),source.getParallelism());
                source.transform("buffer",org.apache.flink.api.common.typeinfo.Types.LIST(org.apache.flink.api.common.typeinfo.TypeInformation.of(FlowRecord.class)),new FlushBuffer())
                        .addSink(new StreamSink(options,node));
                assertTrue(env.getStreamGraph().getJobGraph().isCheckpointingEnabled());
            }
        }
    }

    @Test void filterExitBecomesDelete() throws Exception {
        var op = new RecordTransform("""
            {"kind":"filter","rules":[{"operation":"keep","expression":"active"}]}
            """);
        List<FlowRecord> results = new ArrayList<>();
        var collector = new Collector<FlowRecord>() {
            public void collect(FlowRecord value){results.add(value);}
            public void close(){}
        };
        var row = Sources.parse("{\"id\":1,\"active\":true}").after;
        op.flatMap(new FlowRecord(row, Map.of("active",false)),collector);
        assertEquals(row,results.get(0).before);
        assertNull(results.get(0).after);
        assertThrows(IllegalArgumentException.class,()->Sources.parse("[]"));
    }

    @Test void replayMoveDeleteAndRollback() throws Exception {
        var db = DriverManager.getConnection("jdbc:h2:mem:test;MODE=MySQL;DATABASE_TO_LOWER=TRUE");
        var stmt = db.createStatement();
        stmt.execute("create table dest(id int primary key, name varchar(20))");
        try (var sink = new JdbcTarget(db,"mysql","dest")) {
            var a = Sources.parse("{\"id\":1,\"name\":\"a\"}");
            var b = Sources.parse("{\"id\":2,\"name\":\"b\"}");
            sink.write(List.of(a,a,new FlowRecord(a.after,b.after)));
            var rs = stmt.executeQuery("select * from dest");
            assertTrue(rs.next());
            assertEquals(2,rs.getInt(1));
            assertFalse(rs.next());
            var delete = new FlowRecord(b.after,null);
            assertThrows(java.sql.SQLException.class,()->sink.write(List.of(delete,Sources.parse("{}"))));
            assertTrue(stmt.executeQuery("select * from dest").next());
            sink.write(List.of(delete,delete));
            assertFalse(stmt.executeQuery("select * from dest").next());
        }
    }

    @Test void rejectSelfWrite() {
        var graph = new ObjectMapper().readTree("""
            {"nodes":[{"data":{"category":"数据源","kind":"mysql","connectionId":"a","table":"db.test"}},
                      {"data":{"category":"数据目标","kind":"mysql","connectionId":"a","table":"test"}}]}
            """);
        assertThrows(IllegalArgumentException.class,()->StreamPolicy.validate(graph));
    }
}
