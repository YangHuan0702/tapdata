package com.tapdata.run.stream;

import com.tapdata.engine.Connection;
import com.tapdata.run.config.RunOptions;
import com.tapdata.run.model.FlowNode;
import com.tapdata.run.model.FlowRecord;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import java.util.List;

public interface StreamConnector {
    String kind();

    default DataStream<FlowRecord> source(StreamExecutionEnvironment env, RunOptions options,
                                           FlowNode node, Connection connection) {
        throw new UnsupportedOperationException("不支持实时读取 " + kind());
    }

    interface Target extends AutoCloseable {
        void write(List<FlowRecord> rows) throws Exception;
    }

    default Target target(Connection connection, FlowNode node) throws Exception {
        throw new UnsupportedOperationException("不支持实时写入 " + kind());
    }
}
