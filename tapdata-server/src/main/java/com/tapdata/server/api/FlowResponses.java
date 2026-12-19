package com.tapdata.server.api;

import java.time.OffsetDateTime;
import com.fasterxml.jackson.databind.JsonNode;

public final class FlowResponses {
    private FlowResponses() { }

    public record FlowView(String id, String name, String description, String status,
                           JsonNode graphDefinition, OffsetDateTime createdAt, OffsetDateTime updatedAt) { }

    public record VersionView(String id, String flowId, Integer revision, String name,
                              JsonNode graphDefinition, String specHash, String createdBy,
                              OffsetDateTime createdAt) { }
}
