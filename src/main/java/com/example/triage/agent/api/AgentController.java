package com.example.triage.agent.api;

import com.example.triage.agent.api.dto.AgentResponse;
import com.example.triage.agent.api.dto.UpdateAvailabilityRequest;
import com.example.triage.agent.application.AgentService;

import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;

import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/agents")
@SecurityRequirement(name = "bearerAuth")
@Tag(name = "Agent Self-Service", description = "APIs for agents to manage their own profile and availability")
public class AgentController {

    private final AgentService agentService;

    public AgentController(AgentService agentService) {
        this.agentService = agentService;
    }

    @GetMapping("/me")
    public ResponseEntity<AgentResponse> getMyProfile() {

        AgentResponse response = agentService.getMyProfile();

        return ResponseEntity.ok(response);
    }

    @PatchMapping("/me/availability")
    public ResponseEntity<AgentResponse> updateMyAvailability(
            @Valid @RequestBody UpdateAvailabilityRequest request) {

        AgentResponse response = agentService.updateMyAvailability(request);

        return ResponseEntity.ok(response);
    }
}