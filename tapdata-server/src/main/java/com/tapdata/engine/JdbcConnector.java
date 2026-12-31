package com.tapdata.engine;

import java.util.*;
import tools.jackson.databind.JsonNode;

public abstract class JdbcConnector implements Connector {
    public boolean transactionalJdbc() { return true; }
    protected String metadataSql() { return "SELECT c.table_schema AS ns,c.table_name AS tbl,c.column_name AS field,c.data_type AS dtype,false AS pk FROM information_schema.columns c WHERE c.table_schema NOT IN ('information_schema','pg_catalog') ORDER BY c.table_schema,c.table_name,c.ordinal_position"; }
    public void test(NodeEngine e,Connection c) throws Exception { e.query(c,"SELECT 1",1,30); }
    public Map<String,List<Map<String,Object>>> metadata(NodeEngine e,Connection c) throws Exception {
        return e.jdbcMetadata(c,metadataSql());
    }
    public List<Map<String,Object>> read(NodeEngine e,Connection c,JsonNode n,int limit,Object cursor) throws Exception {
        return e.readJdbc(c,n,limit,cursor);
    }
    public void write(NodeEngine e,Connection c,JsonNode n,List<Map<String,Object>> rows) throws Exception {
        e.writeJdbc(c,n,rows);
    }
    public void validate(NodeEngine e,Connection c,JsonNode n,List<Map<String,Object>> rows) throws Exception {
        e.validateJdbc(c,n,rows);
    }

    public static final class MySQL extends JdbcConnector {
        public int fetchSize() { return Integer.MIN_VALUE; }
        public Info info() { return new Info("mysql","MySQL",3306,true,true,false,Location.DATABASE,false,true); }
        public boolean chunkedJdbc() { return transactionalJdbc(); }
        public String url(Connection c,int timeout) {
            return "jdbc:mysql://"+c.host()+":"+c.port()+"/"+c.database()+"?connectTimeout="+(timeout*1000);
        }
    }

    public static final class PostgreSQL extends JdbcConnector {
        public String schema(Connection c) { return "public"; }
        public String quote() { return "\""; }
        public Info info() { return new Info("postgres","PostgreSQL",5432,true,true,true,Location.DATABASE,false,true); }
        public boolean chunkedJdbc() { return transactionalJdbc(); }
        public String url(Connection c,int timeout) {
            return "jdbc:postgresql://"+c.host()+":"+c.port()+"/"+c.database()+"?options=-c%20statement_timeout%3D"+(timeout*1000);
        }
    }

    public static final class MariaDB extends JdbcConnector {
        public Info info() { return new Info("mariadb","MariaDB",3306,false,false,false,Location.DATABASE,false,true); }
        public boolean chunkedJdbc() { return transactionalJdbc(); }
        public String url(Connection c,int timeout) {
            return "jdbc:mariadb://"+c.host()+":"+c.port()+"/"+c.database()+"?connectTimeout="+(timeout*1000);
        }
    }

    public static final class ClickHouse extends JdbcConnector {
        protected String metadataSql() { return "SELECT database AS ns, table AS tbl, name AS field, type AS dtype, is_in_primary_key AS pk FROM system.columns ORDER BY table, position"; }
        public Info info() { return new Info("warehouse","ClickHouse",8123,false,false,false,Location.DATABASE,false,true); }
        public boolean chunkedJdbc() { return transactionalJdbc(); }
        public String url(Connection c,int timeout) {
            return "jdbc:clickhouse://"+c.host()+":"+c.port()+"/"+c.database();
        }
        public boolean transactionalJdbc() { return false; }
    }
}
