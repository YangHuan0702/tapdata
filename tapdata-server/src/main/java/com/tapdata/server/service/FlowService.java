package com.tapdata.server.service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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

    public FlowService(FlowMapper flowMapper, FlowVersionMapper versionMapper, ObjectMapper objectMapper) {
        this.flowMapper = flowMapper;
        this.versionMapper = versionMapper;
        this.objectMapper = objectMapper;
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
        FlowEntity flow = requireFlow(id);
        flow.setName(request.name().trim());
        flow.setDescription(request.description());
        flow.setGraphDefinition(writeJson(request.graphDefinition()));
        flowMapper.updateById(flow);
        return toView(flowMapper.selectById(id));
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

    private void validateGraph(JsonNode graph) {
        if (!graph.isObject() || !graph.path("nodes").isArray() || !graph.path("edges").isArray()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "graphDefinition must contain nodes and edges arrays");
        }
        Set<String> nodeIds = new HashSet<>();
        for (JsonNode node : graph.path("nodes")) {
            String id = node.path("id").asText("");
            if (id.isBlank() || !nodeIds.add(id)) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Every node must have a unique non-empty id");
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
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Unable to serialize graph definition", exception);
        }
    }

    private JsonNode readJson(String json) {
        try {
            return objectMapper.readTree(json);
        } catch (JsonProcessingException exception) {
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
