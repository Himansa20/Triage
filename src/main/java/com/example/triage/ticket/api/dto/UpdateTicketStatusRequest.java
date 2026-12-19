
package com.example.triage.ticket.api.dto;

import com.example.triage.ticket.domain.TicketStatus;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record UpdateTicketStatusRequest(

        @NotNull(message = "Ticket status is required") TicketStatus status,

        @NotBlank(message = "Status change reason is required") @Size(max = 500, message = "Reason must not exceed 500 characters") String reason

) {
}
