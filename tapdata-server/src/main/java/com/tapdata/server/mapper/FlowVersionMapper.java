package com.tapdata.server.mapper;

import org.apache.ibatis.annotations.Mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.tapdata.server.domain.FlowVersionEntity;

@Mapper
public interface FlowVersionMapper extends BaseMapper<FlowVersionEntity> {
}
