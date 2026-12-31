package com.tapdata.engine;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.charset.Charset;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.time.Duration;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.generic.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.*;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;

public class NodeEngine {
    public NodeEngine(ObjectMapper mapper) { this.mapper = mapper; }

    protected static final int MAX_ROWS = 100_000;
    protected static final long MAX_BYTES = 64L * 1024 * 1024;
    protected static final Pattern IDENTIFIER = Pattern.compile("[\\w$ -]+");
    protected final ObjectMapper mapper;
    public List<Map<String,Object>> read(Connection c, JsonNode node, int limit, Object cursor) throws Exception {
        return Connectors.get(c.kind()).read(this,c,node,limit,cursor);
    }

    List<Map<String,Object>> readJdbc(Connection c, JsonNode node, int limit, Object cursor) throws Exception {
        String kind=c.kind();
        String sql=node.path("query").asText();
        if (sql.isBlank()) sql="SELECT * FROM "+identifier(node.path("table").asText(),kind);
        sql="SELECT * FROM ("+sql+") AS sample_data";
        if (node.hasNonNull("increment") && !node.path("increment").asText().isBlank()) {
            String field=identifier(node.path("increment").asText(),kind);
            if (cursor != null && !cursor.toString().isBlank()) sql += " WHERE "+field+" > "+Long.parseLong(cursor.toString());
            sql += " ORDER BY "+field; limit=Math.min(limit,node.path("batch").asInt(1000)+1);
        }
        return query(c,sql,limit,node.path("timeout").asInt(30));
    }

    public List<Map<String,Object>> parseFile(byte[] raw, JsonNode node, int limit) throws Exception {
        String format=node.path("fileFormat").asText("CSV");
        if ("Parquet".equalsIgnoreCase(format)) return readParquet(raw,limit);
        String text=new String(raw,charset(node.path("encoding").asText("UTF-8")));
        if ("JSONL".equalsIgnoreCase(format)) { List<Map<String,Object>> out=new ArrayList<>(); for(String line:text.split("\\R")){if(!line.isBlank())out.add(mapper.convertValue(mapper.readTree(line),Map.class)); if(out.size()>=limit)break;} return out; }
        String[] lines=text.split("\\R",-1); char delimiter=node.path("delimiter").asText(",").charAt(0); List<String> heads=new ArrayList<>(); int start=0;
        if (node.path("header").asBoolean(true) && lines.length>0) { heads=parseCsv(lines[0],delimiter); start=1; }
        else if(lines.length>0) { for(int i=0;i<parseCsv(lines[0],delimiter).size();i++)heads.add("col"+(i+1)); }
        List<Map<String,Object>> out=new ArrayList<>(); for(int i=start;i<lines.length&&out.size()<limit;i++){if(lines[i].isBlank())continue; List<String> vals=parseCsv(lines[i],delimiter); Map<String,Object> row=new LinkedHashMap<>(); for(int j=0;j<heads.size();j++)row.put(heads.get(j),j<vals.size()?vals.get(j):"");out.add(row);} return out;
    }

    public List<Map<String,Object>> readParquet(byte[] raw,int limit)throws Exception {Path temp=Files.createTempFile("tapdata-read-",".parquet");try{Files.write(temp,raw);try(ParquetReader<GenericRecord> reader=AvroParquetReader.<GenericRecord>builder(new org.apache.hadoop.fs.Path(temp.toUri())).withConf(new Configuration()).build()){List<Map<String,Object>>out=new ArrayList<>();GenericRecord r;while(out.size()<limit&&(r=reader.read())!=null){Map<String,Object> row=new LinkedHashMap<>();for(Schema.Field f:r.getSchema().getFields())row.put(f.name(),r.get(f.name()));out.add(row);}return out;}}finally{Files.deleteIfExists(temp);}}

    public List<Map<String,Object>> transform(JsonNode node,List<Map<String,Object>> inputs) throws Exception {
        ArrayNode rules=(ArrayNode)node.path("rules"); require(rules.isArray()&&!rules.isEmpty(),"请添加处理规则"); List<Map<String,Object>> out=new ArrayList<>(); List<Set<Object>> seen=new ArrayList<>(); for(int i=0;i<rules.size();i++)seen.add(new HashSet<>());
        for(Map<String,Object> original:inputs){Map<String,Object> result="transform".equals(node.path("kind").asText())?new LinkedHashMap<>():new LinkedHashMap<>(original); boolean keep=true;
            for(int i=0;i<rules.size();i++){JsonNode rule=rules.get(i); String op=rule.path("operation").asText(); Map<String,Object> source="map".equals(op)?original:result; Object value=evaluate(rule.path("expression").asText(),source);
                if("keep".equals(op)&&!truthy(value)){keep=false;break;} if("deduplicate".equals(op)&&!seen.get(i).add(value)){keep=false;break;} if("assign".equals(op)||"map".equals(op))result.put(rule.path("field").asText(),value);
            } if(keep)out.add(result);
        } return out;
    }

    private Object evaluate(String expression,Map<String,Object> row) throws Exception {
        String e=expression.trim(); if(e.matches("[A-Za-z_][A-Za-z0-9_]*")) return row.get(e); if(e.startsWith("'")&&e.endsWith("'"))return e.substring(1,e.length()-1).replace("''", "'");
        if(e.matches("-?\\d+"))return Long.valueOf(e); if(e.matches("-?\\d+\\.\\d+"))return Double.valueOf(e);
        String lower=e.toLowerCase(Locale.ROOT);
        if(lower.startsWith("upper(")&&e.endsWith(")"))return String.valueOf(evaluate(e.substring(6,e.length()-1),row)).toUpperCase();
        if(lower.startsWith("lower(")&&e.endsWith(")"))return String.valueOf(evaluate(e.substring(6,e.length()-1),row)).toLowerCase();
        if(lower.startsWith("trim(")&&e.endsWith(")"))return String.valueOf(evaluate(e.substring(5,e.length()-1),row)).trim();
        if(lower.startsWith("length(")&&e.endsWith(")"))return String.valueOf(evaluate(e.substring(7,e.length()-1),row)).length();
        if(lower.startsWith("coalesce(")&&e.endsWith(")")){for(String p:splitArgs(e.substring(9,e.length()-1))) {Object v=evaluate(p,row);if(v!=null)return v;}return null;}
        if(lower.startsWith("replace(")&&e.endsWith(")")){List<String>a=splitArgs(e.substring(8,e.length()-1));return String.valueOf(evaluate(a.get(0),row)).replace(String.valueOf(evaluate(a.get(1),row)),String.valueOf(evaluate(a.get(2),row)));}
        for(String op:List.of("=","!=",">=","<=",">","<")){int i=e.indexOf(op);if(i>0){Object a=evaluate(e.substring(0,i),row),b=evaluate(e.substring(i+op.length()),row);int cmp=String.valueOf(a).compareTo(String.valueOf(b));return switch(op){case "="->Objects.equals(a,b)||cmp==0;case "!="->!Objects.equals(a,b)&&cmp!=0;case ">"->cmp>0;case "<"->cmp<0;case ">="->cmp>=0;default->cmp<=0;};}}
        return row.get(e);
    }

    public void validateTarget(Connection c, JsonNode node, List<Map<String,Object>> rows) throws Exception {
        Connectors.get(c.kind()).validate(this,c,node,rows);
    }

    public void write(Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception {
        Connectors.get(c.kind()).write(this,c,node,rows);
    }

    void validateJdbc(Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception {
        String kind = c.kind();
        Map<String,List<Map<String,Object>>> m=metadata(c);String t=node.path("table").asText();if(!t.contains("."))t=Connectors.get(kind).schema(c)+"."+t;require(m.containsKey(t),"目标表不存在");if(!rows.isEmpty()){Set<String> fields=m.get(t).stream().map(x->String.valueOf(x.get("field"))).collect(Collectors.toSet());Set<String> missing=new LinkedHashSet<>(rows.get(0).keySet());missing.removeAll(fields);require(missing.isEmpty(),"目标缺少字段 "+String.join(", ",missing));}
    }

    void writeJdbc(Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception {
        if (rows.isEmpty()) return;
        String rawTable=node.path("table").asText();
        String table=identifier(rawTable,c.kind());
        List<String> fields=new ArrayList<>(rows.get(0).keySet());
        String sql="INSERT INTO "+table+" ("+fields.stream().map(f->identifier(f,c.kind())).collect(Collectors.joining(","))+") VALUES ("+String.join(",",Collections.nCopies(fields.size(),"?"))+")";
        try(java.sql.Connection db=open(c,30,false)) {
            Map<String,Integer> targetTypes=targetColumnTypes(db,table);
            writeBatch(db, sql, fields, targetTypes, rows, Connectors.get(c.kind()).transactionalJdbc());
        }
    }

    public static void writeBatch(java.sql.Connection db, String sql, List<String> fields,
                           Map<String, Integer> targetTypes, List<Map<String, Object>> rows,
                           boolean transactional) throws SQLException {
        if (transactional) db.setAutoCommit(false);
        try {
            try (PreparedStatement ps = db.prepareStatement(sql)) {
                for (Map<String, Object> row : rows) {
                    for (int i = 0; i < fields.size(); i++) {
                        String field = fields.get(i);
                        Integer targetType = targetTypes.get(field.toLowerCase(Locale.ROOT));
                        if (targetType == null) throw new SQLException("目标表缺少字段 " + field);
                        bindTargetValue(ps, i + 1, targetType, row.get(field), field);
                    }
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            if (transactional) db.commit();
        } catch (SQLException | RuntimeException failure) {
            if (transactional) {
                try {
                    db.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
            }
            throw failure;
        }
    }

    public Map<String,Integer> targetColumnTypes(java.sql.Connection db,String table)throws SQLException {
        try(PreparedStatement ps=db.prepareStatement("SELECT * FROM "+table+" WHERE 1=0");ResultSet rs=ps.executeQuery()) {
            ResultSetMetaData metadata=rs.getMetaData();
            Map<String,Integer> types=new HashMap<>();
            for(int i=1;i<=metadata.getColumnCount();i++) types.put(metadata.getColumnLabel(i).toLowerCase(Locale.ROOT),metadata.getColumnType(i));
            return types;
        }
    }

    public static void bindTargetValue(PreparedStatement statement,int index,int targetType,Object value,String field)throws SQLException {
        if(value==null) { statement.setNull(index,targetType); return; }
        switch(targetType) {
            case Types.CHAR,Types.VARCHAR,Types.LONGVARCHAR,Types.NCHAR,Types.NVARCHAR,Types.LONGNVARCHAR,Types.CLOB,Types.NCLOB,Types.SQLXML -> {
                if(value instanceof byte[] bytes) {
                    try {
                        statement.setString(index,StandardCharsets.UTF_8.newDecoder()
                                .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                                .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                                .decode(java.nio.ByteBuffer.wrap(bytes)).toString());
                    } catch(java.nio.charset.CharacterCodingException e) {
                        throw new SQLException("字段 "+field+" 是文本类型，但源值包含非 UTF-8 二进制数据",e);
                    }
                } else statement.setString(index,String.valueOf(value));
            }
            case Types.BINARY,Types.VARBINARY,Types.LONGVARBINARY,Types.BLOB -> {
                if(value instanceof byte[] bytes) statement.setBytes(index,bytes);
                else if(value instanceof Blob blob) statement.setBlob(index,blob);
                else throw new SQLException("字段 "+field+" 是二进制类型，但源值类型为 "+value.getClass().getName());
            }
            default -> {
                if(value instanceof byte[])
                    throw new SQLException("字段 "+field+" 的目标类型为 "+targetType+"，源值是二进制数据");
                statement.setObject(index,value,targetType);
            }
        }
    }

    void writeFile(Path path,JsonNode node,List<Map<String,Object>> rows)throws Exception {Files.createDirectories(path.getParent());Files.write(path,encodeFile(node,rows));}
    byte[] encodeFile(JsonNode node,List<Map<String,Object>> rows)throws Exception {String format=node.path("fileFormat").asText("CSV");if("Parquet".equalsIgnoreCase(format))return writeParquet(rows);StringBuilder b=new StringBuilder();List<String> fields=new ArrayList<>(rows.get(0).keySet());if("JSONL".equalsIgnoreCase(format)){for(Map<String,Object>r:rows)b.append(mapper.writeValueAsString(r)).append('\n');}else{if(node.path("header").asBoolean(true))b.append(fields.stream().map(this::csv).collect(Collectors.joining(","))).append('\n');for(Map<String,Object>r:rows)b.append(fields.stream().map(f->csv(String.valueOf(r.getOrDefault(f,"")))).collect(Collectors.joining(","))).append('\n');}return b.toString().getBytes(charset(node.path("encoding").asText("UTF-8")));}
    private byte[] writeParquet(List<Map<String,Object>> rows)throws Exception {List<String> fields=new ArrayList<>(rows.get(0).keySet());StringBuilder schemaText=new StringBuilder("{\"type\":\"record\",\"name\":\"tapdata_row\",\"fields\":[");for(int i=0;i<fields.size();i++){if(i>0)schemaText.append(',');schemaText.append("{\"name\":\"").append(fields.get(i).replace("\"","\\\"")).append("\",\"type\":[\"null\",\"string\"],\"default\":null}");}Schema schema=new Schema.Parser().parse(schemaText.append("]}").toString());Path temp=Files.createTempFile("tapdata-write-",".parquet");try(ParquetWriter<GenericRecord> writer=AvroParquetWriter.<GenericRecord>builder(new org.apache.hadoop.fs.Path(temp.toUri())).withSchema(schema).withConf(new Configuration()).build()){for(Map<String,Object>row:rows){GenericRecord r=new GenericData.Record(schema);for(String f:fields){Object v=row.get(f);r.put(f,v==null?null:String.valueOf(v));}writer.write(r);}}byte[] result=Files.readAllBytes(temp);Files.deleteIfExists(temp);return result;}

    protected Map<String,List<Map<String,Object>>> metadata(Connection c) throws Exception {
        return Connectors.get(c.kind()).metadata(this,c);
    }

    Map<String,List<Map<String,Object>>> jdbcMetadata(Connection c,String sql) throws Exception {
        Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();for(Map<String,Object>r:query(c,sql,20000,30))out.computeIfAbsent(r.get("ns")+"."+r.get("tbl"),k->new ArrayList<>()).add(r);return out;}

    public List<Map<String,Object>> query(Connection c,String sql,int limit,int timeout)throws SQLException{try(java.sql.Connection db=open(c,timeout,true);PreparedStatement ps=db.prepareStatement(sql)){ps.setMaxRows(limit);try(ResultSet rs=ps.executeQuery()){List<Map<String,Object>>out=new ArrayList<>();ResultSetMetaData md=rs.getMetaData();while(rs.next()){Map<String,Object>r=new LinkedHashMap<>();for(int i=1;i<=md.getColumnCount();i++)r.put(md.getColumnLabel(i),rs.getObject(i));out.add(r);}return out;}}}
    public java.sql.Connection open(Connection c,int timeout,boolean readOnly)throws SQLException{String url=Connectors.get(c.kind()).url(c,timeout);
        String password=connectionPassword(c);java.sql.Connection db=DriverManager.getConnection(url,c.username(),password);db.setReadOnly(readOnly);return db;}
    Path localPath(Connection c,String key){
        Path root=Path.of(c.rootDirectory()).toAbsolutePath().normalize(), path=root.resolve(key).normalize();
        require(!Path.of(key).isAbsolute()&&!path.equals(root)&&path.startsWith(root),"文件路径越界");
        return path;
    }
    public String connectionPassword(Connection c){
        if(c.password()!=null&&!c.password().isBlank()) return c.password();
        String ref=c.credentialRef();
        return ref==null||ref.isBlank()?"":Optional.ofNullable(System.getenv(ref)).orElse("");
    }
    private Charset charset(String name){try{return Charset.forName(name.replace("-sig",""));}catch(Exception e){return StandardCharsets.UTF_8;}}
    private List<String> parseCsv(String line,char delimiter){List<String>r=new ArrayList<>();StringBuilder b=new StringBuilder();boolean q=false;for(int i=0;i<line.length();i++){char c=line.charAt(i);if(c=='"'&&(i+1==line.length()||line.charAt(i+1)!='"'))q=!q;else if(c=='"'&&i+1<line.length()&&line.charAt(i+1)=='"'){b.append('"');i++;}else if(c==delimiter&&!q){r.add(b.toString());b.setLength(0);}else b.append(c);}r.add(b.toString());return r;}
    private String csv(String s){return '"'+s.replace("\"","\"\"")+'"';}
    private List<String> splitArgs(String s){return Arrays.stream(s.split(",")).map(String::trim).toList();}
    private boolean truthy(Object v){return v!=null&&!Boolean.FALSE.equals(v)&&!(v instanceof Number n&&n.doubleValue()==0)&&!(v instanceof String s&&s.isBlank());}
    public String identifier(String value,String kind){require(value!=null&&!value.isBlank()&&Arrays.stream(value.split("\\.")).allMatch(x->IDENTIFIER.matcher(x).matches()),"表名或列名无效");String q=Connectors.get(kind).quote();String e=q;return Arrays.stream(value.split("\\.")).map(x->q+x+e).collect(Collectors.joining("."));}
    protected void require(boolean condition,String message){if(!condition)throw new IllegalArgumentException(message);}

    public List<Map<String,Object>> source(Connection connection, JsonNode node, Object cursor) throws Exception {
        var rows = read(connection, node, MAX_ROWS, cursor);
        String field = node.path("increment").asText("");
        if (!field.isBlank()) {
            int batch = node.path("batch").asInt(1000);
            Set<Object> seen = new HashSet<>();
            require(rows.stream().allMatch(r -> (r.get(field) instanceof Integer || r.get(field) instanceof Long)
                    && seen.add(r.get(field))), "增量字段需为唯一且非空的递增整数");
            if (rows.size() > batch) rows = rows.subList(0, batch);
        }
        return rows;
    }
}
