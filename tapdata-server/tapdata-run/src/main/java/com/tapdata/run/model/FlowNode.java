package com.tapdata.run.model;

import java.io.Serializable;
import java.util.List;

public record FlowNode(String id, String kind, String category, int order,
                       List<String> parents, String configuration) implements Serializable {}
