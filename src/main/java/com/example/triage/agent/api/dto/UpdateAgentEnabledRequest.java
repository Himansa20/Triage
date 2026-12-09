package com.example.triage.agent.api.dto;

import jakarta.validation.constraints.NotNull;

public record UpdateAgentEnabledRequest(

        @NotNull(message = "Agent enabled status is required") Boolean enabled

) {
}