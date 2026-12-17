
package com.example.triage.ticket.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

public record AssignTicketRequest(

        @NotNull(message = "Agent ID is required") @Positive(message = "Agent ID must be positive") Long agentId,

        @NotBlank(message = "Assignment reason is required") @Size(max = 500, message = "Assignment reason must not exceed 500 characters") String reason

) {
}
