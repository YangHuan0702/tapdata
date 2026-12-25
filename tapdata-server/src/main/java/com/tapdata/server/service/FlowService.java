package com.tapdata.server.service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.tapdata.server.api.FlowRequests.SaveFlow;
import com.tapdata.server.api.FlowResponses.FlowView;
import com.tapdata.server.api.FlowResponses.VersionView;
import com.tapdata.server.domain.FlowEntity;
import com.tapdata.server.domain.FlowVersionEntity;
import com.tapdata.server.mapper.FlowMapper;
import com.tapdata.server.mapper.FlowVersionMapper;

@Service
public class FlowService {
    private final FlowMapper flowMapper;
    private final FlowVersionMapper versionMapper;
    private final ObjectMapper objectMapper;
    private final JdbcClient jdbc;

    public FlowService(FlowMapper flowMapper, FlowVersionMapper versionMapper, ObjectMapper objectMapper, JdbcClient jdbc) {
        this.flowMapper = flowMapper;
        this.versionMapper = versionMapper;
        this.objectMapper = objectMapper;
        this.jdbc = jdbc;
    }

    public List<FlowView> listFlows() {
        return flowMapper.selectList(new LambdaQueryWrapper<FlowEntity>().orderByDesc(FlowEntity::getUpdatedAt))
                .stream().map(this::toView).toList();
    }

    public FlowView getFlow(String id) {
        return toView(requireFlow(id));
    }

    @Transactional
    public FlowView createFlow(SaveFlow request) {
        validateGraph(request.graphDefinition());
        FlowEntity flow = new FlowEntity();
        flow.setId("flow_" + UUID.randomUUID());
        flow.setName(request.name().trim());
        flow.setDescription(request.description());
        flow.setStatus("DRAFT");
        flow.setGraphDefinition(writeJson(request.graphDefinition()));
        flowMapper.insert(flow);
        return toView(flowMapper.selectById(flow.getId()));
    }

    @Transactional
    public FlowView updateFlow(String id, SaveFlow request) {
        validateGraph(request.graphDefinition());
        FlowEntity flow = lock(id, request.expectedUpdatedAt());
        flow.setUpdatedAt(java.time.OffsetDateTime.now());
        flow.setName(request.name().trim());
        flow.setDescription(request.description());
        flow.setGraphDefinition(writeJson(request.graphDefinition()));
        flowMapper.updateById(flow);
        return toView(flowMapper.selectById(id));
    }

    private FlowEntity lock(String id, java.time.OffsetDateTime expected) {
        FlowEntity flow = flowMapper.selectByIdForUpdate(id);
        if (flow == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "流程不存在");
        if (expected != null && !flow.getUpdatedAt().isEqual(expected)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "草稿已被其他窗口修改，请导出本地修改后刷新");
        }
        return flow;
    }

    @Transactional
    public Map<String, Object> snapshot(String id, SaveFlow request) {
        var flow = updateFlow(id, request);
        var version = createVersion(id, "web");
        jdbc.sql("UPDATE flow_version SET note=? WHERE id=?").params(request.note(), version.id()).update();
        return Map.of("flow", flow, "version", version);
    }

    @Transactional
    public FlowView restore(String id, String versionId, java.time.OffsetDateTime expected) {
        var current = lock(id, expected);
        var version = getVersion(id, versionId);
        createVersion(id, "恢复前自动备份");
        return updateFlow(id, new SaveFlow(version.name(), current.getDescription(), version.graphDefinition(), expected, null));
    }

    public List<VersionView> listVersions(String flowId) {
        requireFlow(flowId);
        return versionMapper.selectList(new LambdaQueryWrapper<FlowVersionEntity>()
                        .eq(FlowVersionEntity::getFlowId, flowId)
                        .orderByDesc(FlowVersionEntity::getRevision))
                .stream().map(this::toView).toList();
    }

    public VersionView getVersion(String flowId, String versionId) {
        FlowVersionEntity version = versionMapper.selectOne(new LambdaQueryWrapper<FlowVersionEntity>()
                .eq(FlowVersionEntity::getFlowId, flowId).eq(FlowVersionEntity::getId, versionId));
        if (version == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Flow version not found");
        }
        return toView(version);
    }

    @Transactional
    public VersionView createVersion(String flowId, String createdBy) {
        FlowEntity flow = flowMapper.selectByIdForUpdate(flowId);
        if (flow == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Flow not found");
        }
        validateGraph(readJson(flow.getGraphDefinition()));
        Integer latestRevision = versionMapper.selectList(new LambdaQueryWrapper<FlowVersionEntity>()
                        .select(FlowVersionEntity::getRevision)
                        .eq(FlowVersionEntity::getFlowId, flowId)
                        .orderByDesc(FlowVersionEntity::getRevision)
                        .last("LIMIT 1"))
                .stream().map(FlowVersionEntity::getRevision).findFirst().orElse(0);

        FlowVersionEntity version = new FlowVersionEntity();
        version.setId("version_" + UUID.randomUUID());
        version.setFlowId(flowId);
        version.setRevision(latestRevision + 1);
        version.setName(flow.getName());
        version.setGraphDefinition(flow.getGraphDefinition());
        version.setSpecHash(sha256(flow.getGraphDefinition()));
        version.setCreatedBy(createdBy);
        versionMapper.insert(version);
        return toView(versionMapper.selectById(version.getId()));
    }

    private FlowEntity requireFlow(String id) {
        FlowEntity flow = flowMapper.selectById(id);
        if (flow == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Flow not found");
        }
        return flow;
    }

    private static String textField(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isString() ? value.asText().strip() : "";
    }

    private static void validateNodeConfig(JsonNode data, String kind) {
        if (!data.has("rules")) return;
        JsonNode rules = data.path("rules");
        if (!rules.isArray() || !(kind.equals("filter") || kind.equals("transform"))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid processing rules");
        }
        Set<String> targets = new HashSet<>();
        for (JsonNode rule : rules) {
            String op = textField(rule, "operation");
            String field = textField(rule, "field");
            boolean valid = kind.equals("transform")
                    ? op.equals("map") && !field.isEmpty() && targets.add(field)
                    : Set.of("keep", "deduplicate", "assign").contains(op) && (!op.equals("assign") || !field.isEmpty());
            if (!valid || textField(rule, "expression").isEmpty()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid processing rule or duplicate output field");
            }
        }
    }

    private void validateGraph(JsonNode graph) {
        if (!graph.isObject() || !graph.path("nodes").isArray() || !graph.path("edges").isArray()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "graphDefinition must contain nodes and edges arrays");
        }
        Set<String> nodeIds = new HashSet<>();
        Map<String, String> connections = new HashMap<>();
        for (JsonNode node : graph.path("nodes")) {
            JsonNode data = node.path("data");
            String nodeKind = data.path("kind").asText("");
            validateNodeConfig(data, nodeKind);
            if (nodeKind.equals("local") || nodeKind.equals("s3")) {
                String format = data.path("fileFormat").asText("");
                String path = data.path("filePath").asText("");
                if (!data.hasNonNull("connectionId") || !Set.of("CSV", "JSONL", "Parquet").contains(format)) {
                    throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "File nodes require a connection and file format");
                }
                if (nodeKind.equals("local") && (path.startsWith("/") || path.contains("\\")
                        || path.indexOf(0) >= 0 || List.of(path.split("/")).contains(".."))) {
                    throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "File path must be relative to the connection directory");
                }
            }
            if (data.hasNonNull("connectionId")) {
                String connectionId = data.path("connectionId").asText("");
                String kind = data.path("kind").asText("");
                String previous = connections.put(connectionId, kind);
                if (previous != null && !previous.equals(kind)) {
                    throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Connection type mismatch");
                }
            }
            String id = node.path("id").asText("");
            if (id.isBlank() || !nodeIds.add(id)) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Every node must have a unique non-empty id");
            }
        }
        if (!connections.isEmpty()) {
            var registered = jdbc.sql("SELECT id, kind FROM data_connection WHERE id IN (:ids) FOR KEY SHARE")
                    .param("ids", connections.keySet()).query().listOfRows();
            if (registered.size() != connections.size() || registered.stream()
                    .anyMatch(row -> !row.get("kind").equals(connections.get(row.get("id"))))) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown connection or connection type mismatch");
            }
        }
        for (JsonNode edge : graph.path("edges")) {
            String id = edge.path("id").asText("");
            String source = edge.path("source").asText("");
            String target = edge.path("target").asText("");
            if (id.isBlank() || source.isBlank() || target.isBlank()
                    || !nodeIds.contains(source) || !nodeIds.contains(target)) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Every edge must reference existing nodes and have an id");
            }
        }
    }

    private String writeJson(JsonNode node) {
        try {
            return objectMapper.writeValueAsString(node);
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Unable to serialize graph definition", exception);
        }
    }

    private JsonNode readJson(String json) {
        try {
            return objectMapper.readTree(json);
        } catch (JacksonException exception) {
            throw new IllegalStateException("Stored graph definition is invalid", exception);
        }
    }

    private String sha256(String content) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private FlowView toView(FlowEntity flow) {
        return new FlowView(flow.getId(), flow.getName(), flow.getDescription(), flow.getStatus(),
                readJson(flow.getGraphDefinition()), flow.getCreatedAt(), flow.getUpdatedAt());
    }

    private VersionView toView(FlowVersionEntity version) {
        return new VersionView(version.getId(), version.getFlowId(), version.getRevision(), version.getName(),
                readJson(version.getGraphDefinition()), version.getSpecHash(), version.getCreatedBy(), version.getCreatedAt());
    }
}
