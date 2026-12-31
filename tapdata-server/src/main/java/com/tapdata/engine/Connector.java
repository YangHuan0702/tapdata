package com.tapdata.engine;

import java.util.*;
import tools.jackson.databind.JsonNode;

/** Stateless provider. Use a public no-arg constructor and a ServiceLoader descriptor. */
public interface Connector {
    enum Location { DATABASE, TOPIC, LOCAL, BUCKET }
    record Info(String kind,String name,int port,boolean streamSource,boolean streamSink,boolean cursor,
                Location location,boolean parallelSource,boolean incremental) {
        public Info(String kind,String name,int port,boolean source,boolean sink,boolean cursor) {
            this(kind,name,port,source,sink,cursor,Location.DATABASE,false,false);
        }
    }
    default String quote() { return "`"; }
    default String schema(Connection c) { return c.database(); }
    default int fetchSize() { return 128; }
    default boolean chunkedJdbc() { return false; }
    Info info();
    default boolean transactionalJdbc() { return false; }
    default boolean incremental() { return info().incremental(); }
    default String url(Connection connection,int timeout) { throw new UnsupportedOperationException("非 JDBC 连接"); }
    default void test(NodeEngine engine, Connection connection) throws Exception { metadata(engine,connection); }
    Map<String,List<Map<String,Object>>> metadata(NodeEngine engine, Connection connection) throws Exception;
    List<Map<String,Object>> read(NodeEngine engine, Connection connection, JsonNode config, int limit, Object cursor) throws Exception;
    void write(NodeEngine engine, Connection connection, JsonNode config, List<Map<String,Object>> rows) throws Exception;
    default void validate(NodeEngine engine, Connection connection, JsonNode config, List<Map<String,Object>> rows) throws Exception {}
}
