package com.tapdata.run.stream;

import com.tapdata.engine.NodeEngine;
import com.tapdata.run.model.FlowRecord;
import tools.jackson.databind.ObjectMapper;

import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

/** One transaction per flush. Keys must come from the actual target primary key. */
final class JdbcTarget implements StreamConnector.Target {
    private static final NodeEngine ENGINE = new NodeEngine(new ObjectMapper());
    private final Connection db;
    private final boolean postgres;
    private final String table;
    private final Map<String,Integer> types;
    private final List<String> keys = new ArrayList<>();
    private List<String> fields;
    private PreparedStatement upsert;
    private PreparedStatement delete;

    JdbcTarget(Connection db, String kind, String name) throws SQLException {
        this.db = db;
        postgres = kind.equals("postgres");
        table = ENGINE.identifier(name,kind);
        types = ENGINE.targetColumnTypes(db,table);
        String[] parts = name.split("[.]",-1);
        if (parts.length > 2) throw new SQLException("目标表仅支持 库名或模式名.表名");
        String ns = parts.length == 2 ? parts[0] : postgres ? db.getSchema() : db.getCatalog();
        try (var rs = db.getMetaData().getPrimaryKeys(postgres ? db.getCatalog() : ns,
                postgres ? ns : null, parts[parts.length-1])) {
            while (rs.next()) keys.add(rs.getString("COLUMN_NAME"));
        }
        if (keys.isEmpty()) throw new SQLException("实时目标表必须有主键 " + table);
        if (!postgres) {
            // ON DUPLICATE KEY also matches secondary unique indexes, which can overwrite a different row.
            try (var rs = db.getMetaData().getIndexInfo(ns,null,parts[parts.length-1],true,false)) {
                Map<String,Set<String>> unique = new HashMap<>();
                while (rs.next()) {
                    String index = rs.getString("INDEX_NAME");
                    if (index != null) unique.computeIfAbsent(index, k -> new HashSet<>()).add(rs.getString("COLUMN_NAME"));
                }
                for (var entry : unique.entrySet()) {
                    if (!entry.getValue().containsAll(keys))
                        throw new SQLException("MySQL 存在可能覆盖其他行的唯一索引 " + entry.getKey());
                }
            }
        }
        db.setAutoCommit(false);
    }

    private String quote(String field) {
        if (field.contains(".")) throw new IllegalArgumentException("不支持带点号的列名");
        return ENGINE.identifier(field,postgres ? "postgres" : "mysql");
    }

    private String names(List<String> list) {
        return list.stream().map(this::quote).collect(Collectors.joining(","));
    }

    private void prepare(Map<String,Object> row) throws SQLException {
        fields = new ArrayList<>(row.keySet());
        String updates = fields.stream().filter(f -> !keys.contains(f)).map(this::quote)
                .map(f -> f + (postgres ? "=EXCLUDED."+f : "=VALUES("+f+")")).collect(Collectors.joining(","));
        String suffix = postgres
                ? " ON CONFLICT (" + names(keys) + ") DO " + (updates.isEmpty() ? "NOTHING" : "UPDATE SET "+updates)
                : " ON DUPLICATE KEY UPDATE " + (updates.isEmpty() ? quote(keys.get(0))+"="+quote(keys.get(0)) : updates);
        upsert = db.prepareStatement("INSERT INTO "+table+" ("+names(fields)+") VALUES ("+
                String.join(",",Collections.nCopies(fields.size(),"?"))+")"+suffix);
    }

    private void bind(PreparedStatement ps, List<String> columns, Map<String,Object> row) throws SQLException {
        int i=0;
        for (var field : columns) {
            Integer type = types.get(field.toLowerCase(Locale.ROOT));
            if (type == null) throw new SQLException("目标表缺少字段 " + field);
            NodeEngine.bindTargetValue(ps, ++i, type, row.get(field), field);
        }
    }

    public void write(List<FlowRecord> records) throws SQLException {
        try {
            int pending = 0;
            for (var record : records) {
                var before = record.before;
                var after = record.after;
                for (var key : keys) {
                    if ((before != null && before.get(key)==null) || (after != null && after.get(key)==null))
                        throw new SQLException("映射后的数据缺少目标主键 " + key);
                }
                if (before != null && (after == null || keys.stream().anyMatch(k ->
                        !Objects.deepEquals(before.get(k),after.get(k))))) {
                    if (pending > 0) { upsert.executeBatch(); pending=0; }
                    if (delete == null) delete = db.prepareStatement("DELETE FROM "+table+" WHERE "+
                            keys.stream().map(k -> quote(k)+"=?").collect(Collectors.joining(" AND ")));
                    bind(delete,keys,before);
                    delete.executeUpdate();
                }
                if (after != null) {
                    if (upsert == null) prepare(after);
                    if (fields.size()!=after.size() || !after.keySet().containsAll(fields))
                        throw new SQLException("实时字段发生变化，请配置固定的字段映射");
                    bind(upsert,fields,after);
                    upsert.addBatch();
                    pending++;
                }
            }
            if (pending > 0) upsert.executeBatch();
            db.commit();
        } catch (SQLException | RuntimeException e) {
            try { db.rollback(); } catch (SQLException rollback) { e.addSuppressed(rollback); }
            throw e;
        }
    }

    public void close() throws SQLException { db.close(); }
}
