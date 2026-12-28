package com.tapdata.run.model;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;

public record FlowPlan(String flowId, JsonNode graph, List<FlowNode> nodes) {
}
