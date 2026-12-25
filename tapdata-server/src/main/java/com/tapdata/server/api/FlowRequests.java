package com.tapdata.server.api;

import tools.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public final class FlowRequests {
    private FlowRequests() { }

    public record SaveFlow(
            @NotBlank @Size(max = 120) String name,
            @Size(max = 500) String description,
            @NotNull JsonNode graphDefinition, java.time.OffsetDateTime expectedUpdatedAt, @Size(max=500) String note) { }

    public record CreateVersion(@Size(max = 120) String createdBy) { }
}
