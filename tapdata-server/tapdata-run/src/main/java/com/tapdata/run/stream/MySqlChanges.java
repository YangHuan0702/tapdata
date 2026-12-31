package com.tapdata.run.stream;

import com.tapdata.run.model.FlowRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.source.SourceRecord;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.util.Collector;
import java.util.*;
import java.time.*;

public final class MySqlChanges implements DebeziumDeserializationSchema<FlowRecord> {
    @Override
    public TypeInformation<FlowRecord> getProducedType() {
        return TypeInformation.of(FlowRecord.class);
    }

    @Override
    public void deserialize(SourceRecord record, Collector<FlowRecord> out) {
        if (!(record.value() instanceof Struct value) || value.schema().field("op") == null) return;
        String op = value.getString("op");
        if (!Set.of("r","c","u","d").contains(op))
            throw new IllegalArgumentException("不支持的 CDC 操作 " + op);
        var before = row(value.getStruct("before"));
        var after = row(value.getStruct("after"));
        if ((before == null && ("d".equals(op) || "u".equals(op))) || (after == null && !"d".equals(op)))
            throw new IllegalArgumentException("缺少行镜像，请检查 binlog_row_image=FULL");
        out.collect(new FlowRecord(before,after));
    }

    private Map<String,Object> row(Struct struct) {
        if (struct == null) return null;
        Map<String,Object> row = new LinkedHashMap<>();
        for (var field : struct.schema().fields()) {
            Object value = struct.getWithoutDefault(field.name());
            if (value != null) {
                String type = Objects.toString(field.schema().name(),"");
                value = switch (type) {
                    case "io.debezium.time.Date" -> java.sql.Date.valueOf(LocalDate.ofEpochDay(((Number)value).longValue()));
                    case "io.debezium.time.MicroTime" -> LocalTime.ofNanoOfDay(((Number)value).longValue()*1000);
                    case "io.debezium.time.Timestamp" -> timestamp(((Number)value).longValue()*1000);
                    case "io.debezium.time.MicroTimestamp" -> timestamp(((Number)value).longValue());
                    case "io.debezium.time.ZonedTimestamp" -> java.sql.Timestamp.from(Instant.parse(value.toString()));
                    default -> value;
                };
            }
            row.put(field.name(),value);
        }
        return row;
    }

    private static java.sql.Timestamp timestamp(long micros) {
        return java.sql.Timestamp.valueOf(LocalDateTime.ofEpochSecond(Math.floorDiv(micros,1_000_000),
                Math.floorMod(micros,1_000_000)*1000, ZoneOffset.UTC));
    }
}
