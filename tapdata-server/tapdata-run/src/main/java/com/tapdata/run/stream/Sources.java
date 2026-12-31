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

    public static DataStream<FlowRecord> create(StreamExecutionEnvironment env, RunOptions options,
                                                FlowNode node, Connection c) {
        String table = JSON.readTree(node.configuration()).path("table").asText();
        String name = node.kind() + "-" + node.id();
        if (!node.kind().equals(c.kind())) throw new IllegalArgumentException("源连接类型已改变");
        return switch (c.kind()) {
            case "mysql" -> {
                String qualified = table.contains(".") ? table : c.database() + "." + table;
                if (!qualified.startsWith(c.database() + ".") || qualified.split("[.]",-1).length != 2)
                    throw new IllegalArgumentException("CDC 请选择连接所在数据库的表");
                var source = MySqlSource.<FlowRecord>builder()
                        .hostname(c.host()).port(c.port()).username(c.username()).password(ENGINE.connectionPassword(c))
                        .databaseList(Pattern.quote(c.database())).tableList(Pattern.quote(qualified))
                        .serverId(Integer.toString(10000 + Math.floorMod(options.flowId().hashCode(), 100000000)))
                        .splitSize(256).fetchSize(64).connectionPoolSize(2)
                        .deserializer(new MySqlChanges()).build();
                yield env.fromSource(source, WatermarkStrategy.noWatermarks(),name).uid(node.id());
            }
            case "kafka" -> {
                var p = ENGINE.kafkaProperties(c,false);
                p.remove("auto.offset.reset");
                p.setProperty("max.poll.records","64");
                var source = KafkaSource.<String>builder().setProperties(p)
                        .setBootstrapServers(c.host()+":"+c.port()).setTopics(table)
                        .setGroupId("tapdata-"+options.versionId()+"-"+node.id())
                        .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                        .setValueOnlyDeserializer(new SimpleStringSchema()).build();
                yield env.fromSource(source, WatermarkStrategy.noWatermarks(),name).uid(node.id())
                        .map(Sources::parse).returns(FlowRecord.class).uid("json-"+node.id());
            }
            case "postgres" -> env.addSource(new CursorSource(options,node)).name(name).uid(node.id());
            default -> throw new IllegalArgumentException("未知实时源");
        };
    }

    static FlowRecord parse(String json) {
        var value = JSON.readTree(json);
        if (!value.isObject()) throw new IllegalArgumentException("Kafka 消息必须是 JSON 对象");
        return new FlowRecord(null, JSON.convertValue(value,Map.class));
    }
}
