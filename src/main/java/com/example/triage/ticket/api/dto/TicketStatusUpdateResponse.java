
package com.example.triage.ticket.api.dto;

import com.example.triage.ticket.domain.TicketStatus;

import java.time.LocalDateTime;

public record TicketStatusUpdateResponse(

        Long ticketId,

        String ticketNumber,

        TicketStatus previousStatus,

        TicketStatus status,

        Long assignedAgentId,

        boolean changed,

        LocalDateTime updatedAt,

        String message

) {
}
