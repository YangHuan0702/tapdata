package com.tapdata.server.api;

import java.util.List;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.tapdata.server.api.FlowRequests.CreateVersion;
import com.tapdata.server.api.FlowRequests.SaveFlow;
import com.tapdata.server.api.FlowResponses.FlowView;
import com.tapdata.server.api.FlowResponses.VersionView;
import com.tapdata.server.service.FlowService;

@RestController
@RequestMapping("/api/v1/flows")
public class FlowController {
    private final FlowService flowService;

    public FlowController(FlowService flowService) {
        this.flowService = flowService;
    }

    @GetMapping
    public List<FlowView> listFlows() {
        return flowService.listFlows();
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public FlowView createFlow(@Valid @RequestBody SaveFlow request) {
        return flowService.createFlow(request);
    }

    @GetMapping("/{flowId}")
    public FlowView getFlow(@PathVariable String flowId) {
        return flowService.getFlow(flowId);
    }

    @PutMapping("/{flowId}")
    public FlowView updateFlow(@PathVariable String flowId, @Valid @RequestBody SaveFlow request) {
        return flowService.updateFlow(flowId, request);
    }

    @GetMapping("/{flowId}/versions")
    public List<VersionView> listVersions(@PathVariable String flowId) {
        return flowService.listVersions(flowId);
    }

    @PostMapping("/{flowId}/versions")
    @ResponseStatus(HttpStatus.CREATED)
    public VersionView createVersion(@PathVariable String flowId, @Valid @RequestBody(required = false) CreateVersion request) {
        return flowService.createVersion(flowId, request == null ? null : request.createdBy());
    }

    @GetMapping("/{flowId}/versions/{versionId}")
    public VersionView getVersion(@PathVariable String flowId, @PathVariable String versionId) {
        return flowService.getVersion(flowId, versionId);
    }
}
