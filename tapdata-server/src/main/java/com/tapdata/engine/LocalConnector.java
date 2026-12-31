package com.tapdata.engine;

import java.util.*;
import java.nio.file.*;

import tools.jackson.databind.JsonNode;

public final class LocalConnector implements Connector {
    public Info info() { return new Info("local","本地文件",0,false,false,false,Location.LOCAL,false,false); }

    public Map<String,List<Map<String,Object>>> metadata(NodeEngine e,Connection c) throws Exception {
        Path root=e.localPath(c, "metadata-marker").getParent();Map<String,List<Map<String,Object>>> out=new LinkedHashMap<>();try(var stream=Files.walk(root)){stream.filter(Files::isRegularFile).limit(1000).forEach(p->out.put(root.relativize(p).toString(),List.of()));}return out;
    }

    public List<Map<String,Object>> read(NodeEngine e,Connection c,JsonNode node,int limit,Object cursor) throws Exception {
        Path path=e.localPath(c,node.path("filePath").asText());
        e.require(Files.isRegularFile(path),"文件不存在");
        e.require(Files.size(path)<=NodeEngine.MAX_BYTES,"文件超过 64 MiB");
        return e.parseFile(Files.readAllBytes(path),node,limit);
    }

    public void write(NodeEngine e,Connection c,JsonNode node,List<Map<String,Object>> rows) throws Exception {
        if (rows.isEmpty()) throw new IllegalArgumentException("无输出记录，已保留原文件");
        e.writeFile(e.localPath(c,node.path("filePath").asText()),node,rows);
    }
    public void validate(NodeEngine e,Connection c,JsonNode node,List<Map<String,Object>> rows) {
        e.localPath(c,node.path("filePath").asText());
    }
}
