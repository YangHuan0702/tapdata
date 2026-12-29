package com.tapdata.server.service;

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
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;
import org.apache.avro.Schema;
import org.apache.avro.generic.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.*;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import com.tapdata.server.api.ConnectionController.Connection;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.ArrayNode;

/** Java-native execution engine for flow inspection and batch runs. */
@Service
public class Worker {
    private static final Logger log = LoggerFactory.getLogger(Worker.class);
    private static final int MAX_ROWS = 100_000;
    private static final long MAX_BYTES = 64L * 1024 * 1024;
    private static final Set<String> DATABASES = Set.of("postgres", "mysql", "warehouse");
    private static final Set<String> FILES = Set.of("local", "s3");
    private static final Pattern IDENTIFIER = Pattern.compile("[\\w$ -]+");
    private final ObjectMapper mapper;
    private final Map<String, Thread> running = new ConcurrentHashMap<>();
    private final Semaphore slots = new Semaphore(6);

    public Worker(ObjectMapper mapper) { this.mapper = mapper; }

    public JsonNode cursors(String json) { return mapper.readTree(json); }

    public void stop(String id) {
        Thread thread = running.get(id);
        if (thread != null) thread.interrupt();
    }

    public JsonNode call(String id, Map<String, Object> input) {
        if (!slots.tryAcquire()) return error("执行器繁忙，请重试");
        Thread current = Thread.currentThread();
        running.put(id, current);
        try {
            JsonNode request = mapper.valueToTree(input);
            Map<String, Object> report = new LinkedHashMap<>();
            report.put("metrics", new LinkedHashMap<String, Object>());
            Map<String, Object> result = execute(request, report);
            report.putAll(result);
            return mapper.valueToTree(report);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return error("执行已中止");
        } catch (Exception e) {
            log.error("Worker action failed, executionId={}", id, e);
            String reason = e instanceof IllegalArgumentException || e instanceof SQLException
                    ? String.valueOf(e.getMessage()) : e.getClass().getSimpleName();
            ObjectNode failure = mapper.createObjectNode();
            failure.put("error", reason == null || reason.isBlank() ? "执行失败" : reason.substring(0, Math.min(250, reason.length())));
            failure.put("trace", stackTrace(e));
            return failure;
        } finally {
            running.remove(id);
            slots.release();
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> execute(JsonNode request, Map<String, Object> report) throws Exception {
        String action = request.path("action").asText();
        if ("test".equals(action)) {
            Connection c = mapper.treeToValue(request.path("connection"), Connection.class);
            if (DATABASES.contains(c.kind())) query(c, "SELECT 1", 1, 30);
            else metadata(c);
            return Map.of("message", "连接正常");
        }
        if ("metadata".equals(action)) {
            Connection c = mapper.treeToValue(request.path("connection"), Connection.class);
            return Map.of("tables", metadata(c));
        }
        JsonNode graph = request.path("graph");
        if ("format".equals(action)) return Map.of("sql", graph.path("query").asText());
        List<Connection> connections = mapper.convertValue(request.path("connections"), mapper.getTypeFactory().constructCollectionType(List.class, Connection.class));
        Map<String, Connection> configs = connections.stream().collect(Collectors.toMap(Connection::id, c -> c));
        List<JsonNode> graphNodes = new ArrayList<>();
        graph.path("nodes").forEach(n -> { if (n.path("data").path("enabled").asBoolean(true)) graphNodes.add(n); });
        Map<String, JsonNode> nodes = graphNodes.stream().collect(Collectors.toMap(n -> n.path("id").asText(), n -> n.path("data")));
        Map<String, Set<String>> parents = new LinkedHashMap<>(), children = new LinkedHashMap<>();
        nodes.keySet().forEach(k -> { parents.put(k, new LinkedHashSet<>()); children.put(k, new LinkedHashSet<>()); });
        graph.path("edges").forEach(e -> { String a=e.path("source").asText(), b=e.path("target").asText(); if (nodes.containsKey(a)&&nodes.containsKey(b)){parents.get(b).add(a);children.get(a).add(b);} });
        List<String> order = topological(nodes.keySet(), parents);
        String focus = request.path("focus").asText("");
        if (!focus.isBlank()) {
            require("preview".equals(action) && nodes.containsKey(focus), "请选择已启用的节点");
            Set<String> required = new HashSet<>(); required.add(focus);
            for (int i=order.size()-1;i>=0;i--) if (required.contains(order.get(i))) required.addAll(parents.get(order.get(i)));
            order.removeIf(k -> !required.contains(k));
        }
        require(!order.isEmpty(), "没有可执行节点");
        Map<String,List<Map<String,Object>>> outputs = new HashMap<>();
        Map<String,Object> metrics = (Map<String,Object>) report.get("metrics");
        List<String> destinations = new ArrayList<>();
        Map<String,Object> cursors = request.path("cursors").isObject() ? mapper.convertValue(request.path("cursors"), Map.class) : new HashMap<>();
        for (String key : order) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
            JsonNode node = nodes.get(key); String role=node.path("category").asText(), kind=node.path("kind").asText();
            String label=node.path("label").asText(); long start=System.nanoTime();
            require(!label.isBlank() && node.path("batch").asInt(1000)>=1 && node.path("batch").asInt(1000)<=MAX_ROWS, "名称或批次大小无效");
            require(("数据源".equals(role)) == parents.get(key).isEmpty(), "请检查上游连接");
            if (focus.isBlank()) require(("数据目标".equals(role)) == children.get(key).isEmpty(), "请检查下游连接");
            Connection c = configs.get(node.path("connectionId").asText());
            List<Map<String,Object>> inputs = parents.get(key).stream().sorted().flatMap(p -> outputs.getOrDefault(p,List.of()).stream()).collect(Collectors.toCollection(ArrayList::new));
            List<Map<String,Object>> rows;
            if ("数据源".equals(role)) {
                require(c != null, "请检查数据连接");
                rows=read(c,node, "run".equals(action)?MAX_ROWS:50, cursors.get(key));
                if (node.hasNonNull("increment") && !node.path("increment").asText().isBlank()) {
                    require(DATABASES.contains(kind), "增量模式仅适用于数据库");
                    String field=node.path("increment").asText(); Set<Object> seen=new HashSet<>();
                    require(rows.stream().allMatch(r -> r.get(field) instanceof Integer || r.get(field) instanceof Long) && rows.stream().map(r->r.get(field)).allMatch(seen::add), "增量字段需为唯一且非空的递增整数");
                    if (!rows.isEmpty()) cursors.put(key, rows.get(Math.min(rows.size(),node.path("batch").asInt(1000))-1).get(field));
                }
            } else if ("数据处理".equals(role)) {
                rows=transform(node, inputs);
            } else {
                rows=inputs; c=configs.get(node.path("connectionId").asText()); require(c != null, "请检查数据连接"); destinations.add(key);
                if ("validate".equals(action) || "run".equals(action)) validateTarget(c,node,rows);
            }
            require(rows.size()<=MAX_ROWS, "单批超过 10 万行，请缩小读取范围"); outputs.put(key,rows);
            metrics.put(key, Map.of("label",label,"role",role,"retries",0,"inputs",inputs.size(),"outputs",rows.size(),"ms",(System.nanoTime()-start)/1_000_000.0));
            if ("preview".equals(action) && (key.equals(focus)||children.get(key).isEmpty())) { report.put("before",inputs.stream().limit(50).toList()); report.put("after",rows.stream().limit(50).toList()); }
        }
        if ("run".equals(action)) for (String key:destinations) { JsonNode n=nodes.get(key); write(configs.get(n.path("connectionId").asText()),n,outputs.get(key)); }
        if (!cursors.isEmpty()) report.put("cursors",cursors);
        return Map.of("message", "run".equals(action) ? "执行完成" : "检查通过");
    }

    private List<String> topological(Set<String> keys, Map<String,Set<String>> parents) {
        List<String> out=new ArrayList<>(); Map<String,Set<String>> p=new HashMap<>(); keys.forEach(k->p.put(k,new HashSet<>(parents.get(k))));
        while(!p.isEmpty()){ List<String> ready=p.entrySet().stream().filter(e->e.getValue().isEmpty()).map(Map.Entry::getKey).sorted().toList(); require(!ready.isEmpty(),"流程图存在循环连接"); out.addAll(ready); ready.forEach(p::remove); p.values().forEach(v->v.removeAll(ready)); }
        return out;
    }

    private List<Map<String,Object>> read(Connection c, JsonNode node, int limit, Object cursor) throws Exception {
        String kind=node.path("kind").asText();
        if ("local".equals(kind) || "s3".equals(kind)) return readFile(c,node,limit);
        if ("kafka".equals(kind)) return readKafka(c,node,limit);
        require(DATABASES.contains(kind), "不支持的数据源类型");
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

    private List<Map<String,Object>> readFile(Connection c, JsonNode node, int limit) throws Exception {
        byte[] raw;
        if ("local".equals(c.kind())) {
            Path path=localPath(c,node.path("filePath").asText()); require(Files.isRegularFile(path),"文件不存在");
            require(Files.size(path)<=MAX_BYTES,"文件不存在或超过 64 MiB"); raw=Files.readAllBytes(path);
        } else {
            try(S3Client s3=S3Client.builder().region(Region.of(c.region())).build()) {
                ResponseBytes<GetObjectResponse> object=s3.getObjectAsBytes(GetObjectRequest.builder().bucket(c.bucket()).key(node.path("filePath").asText()).build());
                require(object.asByteArray().length<=MAX_BYTES,"文件超过 64 MiB"); raw=object.asByteArray();
            }
        }
        return parseFile(raw,node,limit);
    }

    private List<Map<String,Object>> parseFile(byte[] raw, JsonNode node, int limit) throws Exception {
        String format=node.path("fileFormat").asText("CSV");
        if ("Parquet".equalsIgnoreCase(format)) return readParquet(raw,limit);
        String text=new String(raw,charset(node.path("encoding").asText("UTF-8")));
        if ("JSONL".equalsIgnoreCase(format)) { List<Map<String,Object>> out=new ArrayList<>(); for(String line:text.split("\\R")){if(!line.isBlank())out.add(mapper.convertValue(mapper.readTree(line),Map.class)); if(out.size()>=limit)break;} return out; }
        String[] lines=text.split("\\R",-1); char delimiter=node.path("delimiter").asText(",").charAt(0); List<String> heads=new ArrayList<>(); int start=0;
        if (node.path("header").asBoolean(true) && lines.length>0) { heads=parseCsv(lines[0],delimiter); start=1; }
        else if(lines.length>0) { for(int i=0;i<parseCsv(lines[0],delimiter).size();i++)heads.add("col"+(i+1)); }
        List<Map<String,Object>> out=new ArrayList<>(); for(int i=start;i<lines.length&&out.size()<limit;i++){if(lines[i].isBlank())continue; List<String> vals=parseCsv(lines[i],delimiter); Map<String,Object> row=new LinkedHashMap<>(); for(int j=0;j<heads.size();j++)row.put(heads.get(j),j<vals.size()?vals.get(j):"");out.add(row);} return out;
    }

    private List<Map<String,Object>> readKafka(Connection c,JsonNode node,int limit)throws Exception {
        Properties p=kafkaProperties(c,false); p.put(ConsumerConfig.GROUP_ID_CONFIG,"tapdata-"+UUID.randomUUID());
        try(KafkaConsumer<byte[],byte[]> consumer=new KafkaConsumer<>(p)){String topic=node.path("table").asText(); require(consumer.listTopics(Duration.ofSeconds(6)).containsKey(topic),"Topic 不存在"); consumer.subscribe(List.of(topic)); List<Map<String,Object>> out=new ArrayList<>(); long end=System.nanoTime()+3_000_000_000L; while(out.size()<limit&&System.nanoTime()<end){for(ConsumerRecord<byte[],byte[]> msg:consumer.poll(Duration.ofMillis(250))){JsonNode value=mapper.readTree(msg.value());require(value.isObject(),"Kafka 消息必须是 JSON 对象");out.add(mapper.convertValue(value,Map.class));if(out.size()>=limit)break;}}return out;}
    }

    private List<Map<String,Object>> readParquet(byte[] raw,int limit)throws Exception {Path temp=Files.createTempFile("tapdata-read-",".parquet");try{Files.write(temp,raw);try(ParquetReader<GenericRecord> reader=AvroParquetReader.<GenericRecord>builder(new org.apache.hadoop.fs.Path(temp.toUri())).withConf(new Configuration()).build()){List<Map<String,Object>>out=new ArrayList<>();GenericRecord r;while(out.size()<limit&&(r=reader.read())!=null){Map<String,Object> row=new LinkedHashMap<>();for(Schema.Field f:r.getSchema().getFields())row.put(f.name(),r.get(f.name()));out.add(row);}return out;}}finally{Files.deleteIfExists(temp);}}

    private List<Map<String,Object>> transform(JsonNode node,List<Map<String,Object>> inputs) throws Exception {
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

    private void validateTarget(Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception { String kind=node.path("kind").asText(); if("local".equals(kind)){localPath(c,node.path("filePath").asText());return;} if(DATABASES.contains(kind)){Map<String,List<Map<String,Object>>> m=metadata(c);String t=node.path("table").asText();if(!t.contains("."))t=("postgres".equals(kind)?"public":c.database())+"."+t;require(m.containsKey(t),"目标表不存在");if(!rows.isEmpty()){Set<String> fields=m.get(t).stream().map(x->String.valueOf(x.get("field"))).collect(Collectors.toSet());Set<String> missing=new LinkedHashSet<>(rows.get(0).keySet());missing.removeAll(fields);require(missing.isEmpty(),"目标缺少字段 "+String.join(", ",missing));}}}

    private void write(Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception {
        if(rows.isEmpty()){if(FILES.contains(c.kind()))throw new IllegalArgumentException("无输出记录，已保留原文件");return;}
        if("local".equals(c.kind())){writeFile(localPath(c,node.path("filePath").asText()),node,rows);return;}
        if("s3".equals(c.kind())){byte[] raw=encodeFile(node,rows);try(S3Client s3=S3Client.builder().region(Region.of(c.region())).build()){s3.putObject(PutObjectRequest.builder().bucket(c.bucket()).key(node.path("filePath").asText()).build(),RequestBody.fromBytes(raw));}return;}
        if("kafka".equals(c.kind())){writeKafka(c,node,rows);return;}
        require(DATABASES.contains(c.kind()),"不支持的目标类型");
        String rawTable=node.path("table").asText();
        String table=identifier(rawTable,c.kind());
        List<String> fields=new ArrayList<>(rows.get(0).keySet());
        String sql="INSERT INTO "+table+" ("+fields.stream().map(f->identifier(f,c.kind())).collect(Collectors.joining(","))+") VALUES ("+String.join(",",Collections.nCopies(fields.size(),"?"))+")";
        try(java.sql.Connection db=open(c,30,false)) {
            Map<String,Integer> targetTypes=targetColumnTypes(db,table);
            writeBatch(db, sql, fields, targetTypes, rows, !"warehouse".equals(c.kind()));
        }
    }

    static void writeBatch(java.sql.Connection db, String sql, List<String> fields,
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

    private Map<String,Integer> targetColumnTypes(java.sql.Connection db,String table)throws SQLException {
        try(PreparedStatement ps=db.prepareStatement("SELECT * FROM "+table+" WHERE 1=0");ResultSet rs=ps.executeQuery()) {
            ResultSetMetaData metadata=rs.getMetaData();
            Map<String,Integer> types=new HashMap<>();
            for(int i=1;i<=metadata.getColumnCount();i++) types.put(metadata.getColumnLabel(i).toLowerCase(Locale.ROOT),metadata.getColumnType(i));
            return types;
        }
    }

    static void bindTargetValue(PreparedStatement statement,int index,int targetType,Object value,String field)throws SQLException {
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

    private void writeKafka(Connection c,JsonNode node,List<Map<String,Object>> rows)throws Exception {Properties p=kafkaProperties(c,true);try(KafkaProducer<byte[],byte[]> producer=new KafkaProducer<>(p)){for(Map<String,Object> row:rows)producer.send(new ProducerRecord<>(node.path("table").asText(),mapper.writeValueAsBytes(row))).get(15,TimeUnit.SECONDS);}}
    private void writeFile(Path path,JsonNode node,List<Map<String,Object>> rows)throws Exception {Files.createDirectories(path.getParent());Files.write(path,encodeFile(node,rows));}
    private byte[] encodeFile(JsonNode node,List<Map<String,Object>> rows)throws Exception {String format=node.path("fileFormat").asText("CSV");if("Parquet".equalsIgnoreCase(format))return writeParquet(rows);StringBuilder b=new StringBuilder();List<String> fields=new ArrayList<>(rows.get(0).keySet());if("JSONL".equalsIgnoreCase(format)){for(Map<String,Object>r:rows)b.append(mapper.writeValueAsString(r)).append('\n');}else{if(node.path("header").asBoolean(true))b.append(fields.stream().map(this::csv).collect(Collectors.joining(","))).append('\n');for(Map<String,Object>r:rows)b.append(fields.stream().map(f->csv(String.valueOf(r.getOrDefault(f,"")))).collect(Collectors.joining(","))).append('\n');}return b.toString().getBytes(charset(node.path("encoding").asText("UTF-8")));}
    private byte[] writeParquet(List<Map<String,Object>> rows)throws Exception {List<String> fields=new ArrayList<>(rows.get(0).keySet());StringBuilder schemaText=new StringBuilder("{\"type\":\"record\",\"name\":\"tapdata_row\",\"fields\":[");for(int i=0;i<fields.size();i++){if(i>0)schemaText.append(',');schemaText.append("{\"name\":\"").append(fields.get(i).replace("\"","\\\"")).append("\",\"type\":[\"null\",\"string\"],\"default\":null}");}Schema schema=new Schema.Parser().parse(schemaText.append("]}").toString());Path temp=Files.createTempFile("tapdata-write-",".parquet");try(ParquetWriter<GenericRecord> writer=AvroParquetWriter.<GenericRecord>builder(new org.apache.hadoop.fs.Path(temp.toUri())).withSchema(schema).withConf(new Configuration()).build()){for(Map<String,Object>row:rows){GenericRecord r=new GenericData.Record(schema);for(String f:fields){Object v=row.get(f);r.put(f,v==null?null:String.valueOf(v));}writer.write(r);}}byte[] result=Files.readAllBytes(temp);Files.deleteIfExists(temp);return result;}

    private Map<String,List<Map<String,Object>>> metadata(Connection c)throws Exception{if("local".equals(c.kind())){Path root=localPath(c, "metadata-marker").getParent();Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();try(var stream=Files.walk(root)){stream.filter(Files::isRegularFile).limit(1000).forEach(p->out.put(root.relativize(p).toString(),List.of()));}return out;} if("s3".equals(c.kind())){try(S3Client s3=S3Client.builder().region(Region.of(c.region())).build()){Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();s3.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(c.bucket()).build()).contents().stream().limit(1000).forEach(x->out.put(x.key(),List.of()));return out;}} if("kafka".equals(c.kind())){try(KafkaConsumer<byte[],byte[]> consumer=new KafkaConsumer<>(kafkaProperties(c,false))){Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();consumer.listTopics(Duration.ofSeconds(6)).keySet().stream().sorted().forEach(x->out.put(x,List.of()));return out;}} require(DATABASES.contains(c.kind()),"不支持的连接类型");String sql="warehouse".equals(c.kind())?"SELECT database AS ns, table AS tbl, name AS field, type AS dtype, is_in_primary_key AS pk FROM system.columns ORDER BY table, position":"SELECT c.table_schema AS ns,c.table_name AS tbl,c.column_name AS field,c.data_type AS dtype,false AS pk FROM information_schema.columns c WHERE c.table_schema NOT IN ('information_schema','pg_catalog') ORDER BY c.table_schema,c.table_name,c.ordinal_position";Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();for(Map<String,Object>r:query(c,sql,20000,30))out.computeIfAbsent(r.get("ns")+"."+r.get("tbl"),k->new ArrayList<>()).add(r);return out;}

    private List<Map<String,Object>> query(Connection c,String sql,int limit,int timeout)throws SQLException{try(java.sql.Connection db=open(c,timeout,true);PreparedStatement ps=db.prepareStatement(sql)){ps.setMaxRows(limit);try(ResultSet rs=ps.executeQuery()){List<Map<String,Object>>out=new ArrayList<>();ResultSetMetaData md=rs.getMetaData();while(rs.next()){Map<String,Object>r=new LinkedHashMap<>();for(int i=1;i<=md.getColumnCount();i++)r.put(md.getColumnLabel(i),rs.getObject(i));out.add(r);}return out;}}}
    private java.sql.Connection open(Connection c,int timeout,boolean readOnly)throws SQLException{String url; if ("postgres".equals(c.kind())) url="jdbc:postgresql://"+c.host()+":"+c.port()+"/"+c.database()+"?options=-c%20statement_timeout%3D"+(timeout*1000); else if ("mysql".equals(c.kind())) url="jdbc:mysql://"+c.host()+":"+c.port()+"/"+c.database()+"?connectTimeout="+(timeout*1000); else if ("warehouse".equals(c.kind())) url="jdbc:clickhouse://"+c.host()+":"+c.port()+"/"+c.database(); else throw new SQLException("不支持的连接类型");String password=connectionPassword(c);java.sql.Connection db=DriverManager.getConnection(url,c.username(),password);db.setReadOnly(readOnly);return db;}
    private Properties kafkaProperties(Connection c,boolean producer){Properties p=new Properties();p.put(producer?ProducerConfig.BOOTSTRAP_SERVERS_CONFIG:ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,c.host()+":"+c.port());if (producer) { p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()); p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()); }if(!producer){p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,ByteArrayDeserializer.class.getName());p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,ByteArrayDeserializer.class.getName());p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,"false");}if(c.username()!=null&&!c.username().isBlank()){p.put("security.protocol","SASL_SSL");p.put("sasl.mechanism","PLAIN");p.put("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\""+c.username()+"\" password=\""+connectionPassword(c)+"\";");}return p;}
    private Path localPath(Connection c,String key){
        Path root=Path.of(c.rootDirectory()).toAbsolutePath().normalize(), path=root.resolve(key).normalize();
        require(!Path.of(key).isAbsolute()&&!path.equals(root)&&path.startsWith(root),"文件路径越界");
        return path;
    }
    private String connectionPassword(Connection c){
        if(c.password()!=null&&!c.password().isBlank()) return c.password();
        String ref=c.credentialRef();
        return ref==null||ref.isBlank()?"":Optional.ofNullable(System.getenv(ref)).orElse("");
    }
    private Charset charset(String name){try{return Charset.forName(name.replace("-sig",""));}catch(Exception e){return StandardCharsets.UTF_8;}}
    private List<String> parseCsv(String line,char delimiter){List<String>r=new ArrayList<>();StringBuilder b=new StringBuilder();boolean q=false;for(int i=0;i<line.length();i++){char c=line.charAt(i);if(c=='"'&&(i+1==line.length()||line.charAt(i+1)!='"'))q=!q;else if(c=='"'&&i+1<line.length()&&line.charAt(i+1)=='"'){b.append('"');i++;}else if(c==delimiter&&!q){r.add(b.toString());b.setLength(0);}else b.append(c);}r.add(b.toString());return r;}
    private String csv(String s){return '"'+s.replace("\"","\"\"")+'"';}
    private List<String> splitArgs(String s){return Arrays.stream(s.split(",")).map(String::trim).toList();}
    private boolean truthy(Object v){return v!=null&&!Boolean.FALSE.equals(v)&&!(v instanceof Number n&&n.doubleValue()==0)&&!(v instanceof String s&&s.isBlank());}
    private String identifier(String value,String kind){require(value!=null&&!value.isBlank()&&Arrays.stream(value.split("\\.")).allMatch(x->IDENTIFIER.matcher(x).matches()),"表名或列名无效");String q="postgres".equals(kind)?"\"":"`";String e="postgres".equals(kind)?"\"":"`";return Arrays.stream(value.split("\\.")).map(x->q+x+e).collect(Collectors.joining("."));}
    private void require(boolean condition,String message){if(!condition)throw new IllegalArgumentException(message);}
    private JsonNode error(String reason){ObjectNode n=mapper.createObjectNode();n.put("error",reason);return n;}
    private String stackTrace(Throwable error) {
        StringWriter output = new StringWriter();
        error.printStackTrace(new PrintWriter(output));
        String trace = output.toString();
        return trace.length() <= 20000 ? trace : trace.substring(0, 20000) + "\n... 堆栈已截断";
    }
}
