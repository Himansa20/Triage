
package com.example.triage.ticket.api.dto;

import com.example.triage.ticket.domain.AssignmentType;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;

import java.time.LocalDateTime;

public record AdminTicketResponse(

        Long id,

        String ticketNumber,

        String subject,

        String description,

        TicketCategory category,

        TicketStatus status,

        Long customerId,

        String customerName,

        boolean assigned,

        Long assignedAgentId,

        String assignedAgentName,

        AssignmentType assignmentType,

        LocalDateTime assignedAt,

        LocalDateTime createdAt,

        LocalDateTime updatedAt

) {
}
