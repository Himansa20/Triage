
package com.example.triage.ticket.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record UnassignTicketRequest(

        @NotBlank(message = "Unassignment reason is required") @Size(max = 500, message = "Unassignment reason must not exceed 500 characters") String reason

) {
}
