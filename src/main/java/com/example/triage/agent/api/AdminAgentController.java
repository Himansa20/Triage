package com.example.triage.agent.api;

import com.example.triage.agent.api.dto.AgentResponse;
import com.example.triage.agent.api.dto.CreateAgentRequest;
import com.example.triage.agent.api.dto.UpdateExpertiseRequest;
import com.example.triage.agent.api.dto.UpdateCapacityRequest;
import com.example.triage.agent.api.dto.UpdateAgentEnabledRequest;
import com.example.triage.agent.application.AgentService;

import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/admin/agents")
@SecurityRequirement(name = "bearerAuth")
@Tag(name = "Admin Agent Management", description = "Administrative APIs for managing support agents")
public class AdminAgentController {

    private final AgentService agentService;

    public AdminAgentController(AgentService agentService) {
        this.agentService = agentService;
    }

    @PostMapping
    public ResponseEntity<AgentResponse> createAgent(
            @Valid @RequestBody CreateAgentRequest request) {

        AgentResponse response = agentService.createAgent(request);

        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(response);
    }

    @GetMapping
    public ResponseEntity<List<AgentResponse>> getAllAgents() {

        List<AgentResponse> response = agentService.getAllAgents();

        return ResponseEntity.ok(response);
    }

    @GetMapping("/{id}")
    public ResponseEntity<AgentResponse> getAgentById(
            @PathVariable("id") Long id) {

        AgentResponse response = agentService.getAgentById(id);

        return ResponseEntity.ok(response);
    }

    @PatchMapping("/{id}/expertise")
    public ResponseEntity<AgentResponse> updateExpertise(
            @PathVariable("id") Long id,
            @Valid @RequestBody UpdateExpertiseRequest request) {

        AgentResponse response = agentService.updateExpertise(id, request);

        return ResponseEntity.ok(response);
    }

    @PatchMapping("/{id}/capacity")
    public ResponseEntity<AgentResponse> updateCapacity(
            @PathVariable("id") Long id,
            @Valid @RequestBody UpdateCapacityRequest request) {

        AgentResponse response = agentService.updateCapacity(id, request);

        return ResponseEntity.ok(response);
    }

    @PatchMapping("/{id}/enabled")
    public ResponseEntity<AgentResponse> updateEnabledStatus(
            @PathVariable("id") Long id,
            @Valid @RequestBody UpdateAgentEnabledRequest request) {

        AgentResponse response = agentService.updateEnabledStatus(id, request);

        return ResponseEntity.ok(response);
    }
}