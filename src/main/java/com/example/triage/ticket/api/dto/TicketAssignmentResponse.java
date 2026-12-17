
package com.example.triage.ticket.api.dto;

import com.example.triage.ticket.domain.AssignmentType;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;

import java.time.LocalDateTime;

public record TicketAssignmentResponse(

        Long ticketId,

        String ticketNumber,

        TicketCategory category,

        TicketStatus status,

        boolean assigned,

        Long assignedAgentId,

        String assignedAgentName,

        AssignmentType assignmentType,

        LocalDateTime assignedAt,

        LocalDateTime updatedAt,

        boolean changed,

        String message

) {
}
