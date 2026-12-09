package com.example.triage.agent.api.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

public record UpdateCapacityRequest(

        @NotNull(message = "Maximum active ticket capacity is required") @Min(value = 1, message = "Maximum active ticket capacity must be at least 1") Integer maxActiveTickets

) {
}