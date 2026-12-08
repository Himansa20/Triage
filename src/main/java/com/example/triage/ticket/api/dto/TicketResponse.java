
package com.example.triage.ticket.api.dto;

import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;

import java.time.LocalDateTime;

public record TicketResponse(

    Long id,
    String ticketNumber,
    String subject,
    String description,
    TicketCategory category,
    TicketStatus status,
    LocalDateTime createdAt,
    LocalDateTime updatedAt

) {

    public static TicketResponse from(Ticket ticket) {

        return new TicketResponse(
                ticket.getId(),
                ticket.getTicketNumber(),
                ticket.getSubject(),
                ticket.getDescription(),
                ticket.getCategory(),
                ticket.getStatus(),
                ticket.getCreatedAt(),
                ticket.getUpdatedAt()
        );
    }
}
