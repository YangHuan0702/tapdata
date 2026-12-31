package com.tapdata.run.stream;

import com.tapdata.engine.Connection;
import com.tapdata.engine.NodeEngine;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import tools.jackson.databind.ObjectMapper;
import java.util.*;
import java.util.regex.Pattern;

public final class Sources {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final NodeEngine ENGINE = new NodeEngine(JSON);

    private static final Map<String,StreamConnector> PLUGINS = new HashMap<>();
    static {
        for (var plugin : ServiceLoader.load(StreamConnector.class, StreamConnector.class.getClassLoader())) {
            if (PLUGINS.putIfAbsent(plugin.kind(),plugin)!=null)
                throw new IllegalStateException("重复的实时连接器 "+plugin.kind());
        }
    }

    static StreamConnector get(String kind) {
        var plugin = PLUGINS.get(kind);
        if (plugin == null) throw new IllegalArgumentException("运行镜像缺少实时连接器 "+kind);
        return plugin;
    }

    public static DataStream<FlowRecord> create(StreamExecutionEnvironment env, RunOptions options,
                                                FlowNode node, Connection c) {
        if (!node.kind().equals(c.kind())) throw new IllegalArgumentException("源连接类型已改变");
        return get(c.kind()).source(env, options, node, c);
    }

    private abstract static class Jdbc implements StreamConnector {
        public Target target(Connection c, FlowNode node) throws Exception {
            var db = ENGINE.open(c,30,false);
            try {
                return new JdbcTarget(db,c.kind(),JSON.readTree(node.configuration()).path("table").asText());
            } catch (Exception e) {
                db.close();
                throw e;
            }
        }
    }

    public static final class Mysql extends Jdbc {
        public String kind() { return "mysql"; }
        public DataStream<FlowRecord> source(StreamExecutionEnvironment env, RunOptions options,
                                              FlowNode node, Connection c) {
            String name = node.kind() + "-" + node.id();
            String table = JSON.readTree(node.configuration()).path("table").asText();
            String qualified = table.contains(".") ? table : c.database() + "." + table;
            if (!qualified.startsWith(c.database() + ".") || qualified.split("[.]",-1).length != 2)
                throw new IllegalArgumentException("CDC 请选择连接所在数据库的表");
            var source = MySqlSource.<FlowRecord>builder()
                    .hostname(c.host()).port(c.port()).username(c.username()).password(ENGINE.connectionPassword(c))
                    .databaseList(Pattern.quote(c.database())).tableList(Pattern.quote(qualified))
                    .serverId(Integer.toString(10000 + Math.floorMod(options.flowId().hashCode(), 100000000)))
                    .splitSize(256).fetchSize(64).connectionPoolSize(2)
                    .deserializer(new MySqlChanges()).build();
            return env.fromSource(source, WatermarkStrategy.noWatermarks(),name).uid(node.id());
        }
    }

    public static final class Postgres extends Jdbc {
        public String kind() { return "postgres"; }
        public DataStream<FlowRecord> source(StreamExecutionEnvironment env, RunOptions options,
                                              FlowNode node, Connection c) {
            String name = node.kind() + "-" + node.id();
            return env.addSource(new CursorSource(options,node)).name(name).uid(node.id());
        }
    }

    public static final class Kafka implements StreamConnector {
        public String kind() { return "kafka"; }
        public DataStream<FlowRecord> source(StreamExecutionEnvironment env, RunOptions options,
                                              FlowNode node, Connection c) {
            String name = node.kind() + "-" + node.id();
            String table = JSON.readTree(node.configuration()).path("table").asText();
            var p = com.tapdata.engine.KafkaConnector.properties(ENGINE,c,false);
            p.remove("auto.offset.reset");
            p.setProperty("max.poll.records","64");
            var source = KafkaSource.<String>builder().setProperties(p)
                    .setBootstrapServers(c.host()+":"+c.port()).setTopics(table)
                    .setGroupId("tapdata-"+options.versionId()+"-"+node.id())
                    .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                    .setValueOnlyDeserializer(new SimpleStringSchema()).build();
            return env.fromSource(source, WatermarkStrategy.noWatermarks(),name).uid(node.id()).setParallelism(options.parallelism())
                    .map(Sources::parse).returns(FlowRecord.class).uid("json-"+node.id()).setParallelism(options.parallelism());
        }
    }

    static FlowRecord parse(String json) {
        var value = JSON.readTree(json);
        if (!value.isObject()) throw new IllegalArgumentException("Kafka 消息必须是 JSON 对象");
        return new FlowRecord(null, JSON.convertValue(value,Map.class));
    }
}
