
package com.example.triage.ticket.api.dto;

import com.example.triage.ticket.domain.AssignmentAction;
import com.example.triage.ticket.domain.AssignmentType;

import java.time.LocalDateTime;

public record AssignmentHistoryResponse(

        Long id,

        Long ticketId,

        Long previousAgentId,

        String previousAgentName,

        Long newAgentId,

        String newAgentName,

        AssignmentAction action,

        AssignmentType assignmentType,

        Long performedByUserId,

        String performedByName,

        String reason,

        LocalDateTime createdAt

) {
}
