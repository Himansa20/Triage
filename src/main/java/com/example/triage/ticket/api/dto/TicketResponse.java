
package com.example.triage.ticket.api.dto;

import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.ticket.domain.AssignmentType;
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
        LocalDateTime updatedAt,

        // Assignment information

        boolean assigned,
        Long assignedAgentId,
        String assignedAgentName,
        AssignmentType assignmentType,
        LocalDateTime assignedAt

) {

    public static TicketResponse from(Ticket ticket) {

        AgentProfile assignedAgent = ticket.getAssignedAgent();

        return new TicketResponse(
                ticket.getId(),
                ticket.getTicketNumber(),
                ticket.getSubject(),
                ticket.getDescription(),
                ticket.getCategory(),
                ticket.getStatus(),
                ticket.getCreatedAt(),
                ticket.getUpdatedAt(),

                // Assignment information

                ticket.isAssigned(),

                assignedAgent == null
                        ? null
                        : assignedAgent.getId(),

                assignedAgent == null
                        ? null
                        : assignedAgent.getUser().getName(),

                ticket.getAssignmentType(),

                ticket.getAssignedAt());
    }
}
