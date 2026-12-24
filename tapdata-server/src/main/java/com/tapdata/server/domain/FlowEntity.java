package com.tapdata.server.domain;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.OffsetDateTime;

@TableName(value = "flow", autoResultMap = true)
@Data
public class FlowEntity {
    @TableId(type = IdType.INPUT)
    private String id;
    private String name;
    private String description;
    private String status;
    @TableField(value = "graph_definition", typeHandler = JsonbTypeHandler.class)
    private String graphDefinition;
    private OffsetDateTime createdAt;
    private OffsetDateTime updatedAt;

}
