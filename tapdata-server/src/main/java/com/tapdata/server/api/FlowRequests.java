package com.tapdata.server.api;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public final class FlowRequests {
    private FlowRequests() { }

    public record SaveFlow(
            @NotBlank @Size(max = 120) String name,
            @Size(max = 500) String description,
            @NotNull JsonNode graphDefinition) { }

    public record CreateVersion(@Size(max = 120) String createdBy) { }
}
