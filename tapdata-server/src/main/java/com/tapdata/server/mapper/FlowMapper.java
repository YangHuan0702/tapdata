package com.tapdata.server.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Select;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.tapdata.server.domain.FlowEntity;

@Mapper
public interface FlowMapper extends BaseMapper<FlowEntity> {
    @Select("SELECT * FROM flow WHERE id = #{id} FOR UPDATE")
    FlowEntity selectByIdForUpdate(String id);
}
