package com.example.triage.agent.api.dto;

import com.example.triage.agent.domain.AgentAvailability;

import jakarta.validation.constraints.NotNull;

public record UpdateAvailabilityRequest(

        @NotNull(message = "Agent availability is required") AgentAvailability availability

) {
}