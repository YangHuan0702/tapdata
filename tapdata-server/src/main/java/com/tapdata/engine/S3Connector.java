package com.tapdata.engine;

import java.util.*;

import tools.jackson.databind.JsonNode;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.core.sync.RequestBody;

public final class S3Connector implements Connector {
    public Info info() { return new Info("s3","Amazon S3",0,false,false,false,Location.BUCKET,false,false); }

    public Map<String,List<Map<String,Object>>> metadata(NodeEngine e,Connection c) throws Exception {
        try(S3Client s3=S3Client.builder().region(Region.of(c.region())).build()){Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();s3.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(c.bucket()).build()).contents().stream().limit(1000).forEach(x->out.put(x.key(),List.of()));return out;}
    }

    public List<Map<String,Object>> read(NodeEngine e,Connection c,JsonNode node,int limit,Object cursor) throws Exception {
        try(var s3=S3Client.builder().region(Region.of(c.region())).build();
            var stream=s3.getObject(GetObjectRequest.builder().bucket(c.bucket()).key(node.path("filePath").asText()).build())) {
            e.require(stream.response().contentLength()<=NodeEngine.MAX_BYTES,"文件超过 64 MiB");
            return e.parseFile(stream.readAllBytes(),node,limit);
        }
    }

    public void write(NodeEngine e,Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception {
        if (rows.isEmpty()) throw new IllegalArgumentException("无输出记录，已保留原文件");
        byte[] raw=e.encodeFile(node,rows);try(S3Client s3=S3Client.builder().region(Region.of(c.region())).build()){s3.putObject(PutObjectRequest.builder().bucket(c.bucket()).key(node.path("filePath").asText()).build(),RequestBody.fromBytes(raw));}
    }
}
