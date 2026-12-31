package com.tapdata.engine;

import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import java.util.concurrent.TimeUnit;
import java.time.Duration;
import tools.jackson.databind.JsonNode;


public final class KafkaConnector implements Connector {
    public static Properties properties(NodeEngine engine,Connection c,boolean producer){Properties p=new Properties();p.put(producer?ProducerConfig.BOOTSTRAP_SERVERS_CONFIG:ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,c.host()+":"+c.port());if (producer) { p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()); p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()); }if(!producer){p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,ByteArrayDeserializer.class.getName());p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,ByteArrayDeserializer.class.getName());p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,"false");}if(c.username()!=null&&!c.username().isBlank()){p.put("security.protocol","SASL_SSL");p.put("sasl.mechanism","PLAIN");p.put("sasl.jaas.config","org.apache.kafka.common.security.plain.PlainLoginModule required username=\""+c.username()+"\" password=\""+engine.connectionPassword(c)+"\";");}return p;}

    public Info info() { return new Info("kafka","Kafka",9092,true,false,false,Location.TOPIC,true,false); }

    public Map<String,List<Map<String,Object>>> metadata(NodeEngine e,Connection c) throws Exception {
        try(KafkaConsumer<byte[],byte[]> consumer=new KafkaConsumer<>(properties(e,c,false))){Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();consumer.listTopics(Duration.ofSeconds(6)).keySet().stream().sorted().forEach(x->out.put(x,List.of()));return out;}
    }

    public List<Map<String,Object>> read(NodeEngine e,Connection c,JsonNode node,int limit,Object cursor) throws Exception {
        var props=properties(e,c,false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,"tapdata-"+UUID.randomUUID());
        try(var consumer=new KafkaConsumer<byte[],byte[]>(props)) {
            String topic=node.path("table").asText();
            e.require(consumer.listTopics(Duration.ofSeconds(6)).containsKey(topic),"Topic 不存在");
            consumer.subscribe(List.of(topic));
            List<Map<String,Object>> out=new ArrayList<>();
            long end=System.nanoTime()+3_000_000_000L;
            while(out.size()<limit && System.nanoTime()<end) {
                for(var msg:consumer.poll(Duration.ofMillis(250))) {
                    JsonNode value=e.mapper.readTree(msg.value());
                    e.require(value.isObject(),"Kafka 消息必须是 JSON 对象");
                    out.add(e.mapper.convertValue(value,Map.class));
                    if(out.size()>=limit) break;
                }
            }
            return out;
        }
    }

    public void write(NodeEngine e,Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception {
        if (rows.isEmpty()) return;
        try(var producer=new KafkaProducer<byte[],byte[]>(properties(e,c,true))) {
            for(var row:rows)
                producer.send(new ProducerRecord<>(node.path("table").asText(),e.mapper.writeValueAsBytes(row)))
                        .get(15,TimeUnit.SECONDS);
        }
    }
}
