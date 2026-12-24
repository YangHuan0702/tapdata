package com.tapdata.server.domain;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.OffsetDateTime;

@TableName(value = "flow_version", autoResultMap = true)
@Data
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
}
