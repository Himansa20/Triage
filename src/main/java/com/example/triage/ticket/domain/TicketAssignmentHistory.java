
package com.example.triage.ticket.domain;

import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.identity.domain.User;
import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.Objects;

@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@Entity
@Table(name = "ticket_assignment_history", indexes = {
        @Index(name = "idx_assignment_history_ticket_created", columnList = "ticket_id, created_at")
})
public class TicketAssignmentHistory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "ticket_id", nullable = false, updatable = false)
    private Ticket ticket;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "previous_agent_id", updatable = false)
    private AgentProfile previousAgent;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "new_agent_id", updatable = false)
    private AgentProfile newAgent;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, updatable = false, length = 20)
    private AssignmentAction action;

    @Enumerated(EnumType.STRING)
    @Column(name = "assignment_type", nullable = false, updatable = false, length = 20)
    private AssignmentType assignmentType;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "performed_by", updatable = false)
    private User performedBy;

    @Column(length = 500, updatable = false)
    private String reason;

    @Column(name = "created_at", nullable = false, updatable = false)
    private LocalDateTime createdAt;

    public TicketAssignmentHistory(
            Ticket ticket,
            AgentProfile previousAgent,
            AgentProfile newAgent,
            AssignmentAction action,
            AssignmentType assignmentType,
            User performedBy,
            String reason) {
        this.ticket = Objects.requireNonNull(
                ticket,
                "Ticket must not be null");

        this.action = Objects.requireNonNull(
                action,
                "Assignment action must not be null");

        this.assignmentType = Objects.requireNonNull(
                assignmentType,
                "Assignment type must not be null");

        validateAgentTransition(
                previousAgent,
                newAgent,
                action);

        validateAssignmentDetails(
                action,
                assignmentType,
                performedBy,
                reason);

        this.previousAgent = previousAgent;
        this.newAgent = newAgent;
        this.performedBy = performedBy;
        this.reason = reason == null
                ? null
                : reason.trim();

        this.createdAt = LocalDateTime.now();
    }

    private void validateAgentTransition(
            AgentProfile previousAgent,
            AgentProfile newAgent,
            AssignmentAction action) {
        if (previousAgent != null
                && previousAgent.getId() == null) {
            throw new IllegalArgumentException(
                    "Previous agent profile must be persisted");
        }

        if (newAgent != null
                && newAgent.getId() == null) {
            throw new IllegalArgumentException(
                    "New agent profile must be persisted");
        }

        switch (action) {
            case ASSIGNED -> {
                if (previousAgent != null || newAgent == null) {
                    throw new IllegalArgumentException(
                            "Invalid ASSIGNED agent transition");
                }
            }

            case REASSIGNED -> {
                if (previousAgent == null
                        || newAgent == null
                        || Objects.equals(
                                previousAgent.getId(),
                                newAgent.getId())) {
                    throw new IllegalArgumentException(
                            "Invalid REASSIGNED agent transition");
                }
            }

            case UNASSIGNED -> {
                if (previousAgent == null || newAgent != null) {
                    throw new IllegalArgumentException(
                            "Invalid UNASSIGNED agent transition");
                }
            }
        }
    }

    private void validateAssignmentDetails(
            AssignmentAction action,
            AssignmentType assignmentType,
            User performedBy,
            String reason) {
        if (assignmentType == AssignmentType.AUTOMATIC
                && action != AssignmentAction.ASSIGNED) {
            throw new IllegalArgumentException(
                    "Automatic routing can only assign "
                            + "unassigned tickets");
        }

        if (assignmentType == AssignmentType.MANUAL) {
            if (performedBy == null) {
                throw new IllegalArgumentException(
                        "Manual assignment requires a user");
            }

            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException(
                        "Manual assignment requires a reason");
            }
        }

        if (reason != null && reason.trim().length() > 500) {
            throw new IllegalArgumentException(
                    "Assignment reason must not exceed "
                            + "500 characters");
        }
    }
}
