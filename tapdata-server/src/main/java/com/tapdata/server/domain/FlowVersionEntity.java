package com.tapdata.server.domain;

import java.time.OffsetDateTime;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

@TableName(value = "flow_version", autoResultMap = true)
public class FlowVersionEntity {
    @TableId(type = IdType.INPUT)
    private String id;
    private String flowId;
    private Integer revision;
    private String name;
    @TableField(value = "graph_definition", typeHandler = JsonbTypeHandler.class)
    private String graphDefinition;
    private String specHash;
    private String createdBy;
    private OffsetDateTime createdAt;

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getFlowId() { return flowId; }
    public void setFlowId(String flowId) { this.flowId = flowId; }
    public Integer getRevision() { return revision; }
    public void setRevision(Integer revision) { this.revision = revision; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getGraphDefinition() { return graphDefinition; }
    public void setGraphDefinition(String graphDefinition) { this.graphDefinition = graphDefinition; }
    public String getSpecHash() { return specHash; }
    public void setSpecHash(String specHash) { this.specHash = specHash; }
    public String getCreatedBy() { return createdBy; }
    public void setCreatedBy(String createdBy) { this.createdBy = createdBy; }
    public OffsetDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(OffsetDateTime createdAt) { this.createdAt = createdAt; }
}
