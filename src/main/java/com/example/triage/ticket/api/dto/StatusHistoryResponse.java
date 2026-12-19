
package com.example.triage.ticket.api.dto;

import com.example.triage.ticket.domain.TicketStatus;

import java.time.LocalDateTime;

public record StatusHistoryResponse(

        Long id,

        Long ticketId,

        TicketStatus previousStatus,

        TicketStatus newStatus,

        Long performedByUserId,

        String performedByName,

        String reason,

        LocalDateTime createdAt

) {
}
