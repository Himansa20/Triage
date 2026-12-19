
package com.example.triage.ticket.domain;

import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.identity.domain.User;
import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.Objects;
import java.util.UUID;

@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@Entity
@Table(name = "tickets", uniqueConstraints = {
        @UniqueConstraint(name = "uk_tickets_ticket_number", columnNames = "ticket_number")
})
public class Ticket {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "ticket_number", nullable = false, unique = true, updatable = false, length = 36)
    private String ticketNumber;

    @Column(nullable = false, length = 200)
    private String subject;

    @Column(nullable = false, columnDefinition = "TEXT")
    private String description;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private TicketCategory category;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private TicketStatus status;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "customer_id", nullable = false)
    private User customer;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "assigned_agent_id")
    private AgentProfile assignedAgent;

    @Enumerated(EnumType.STRING)
    @Column(name = "assignment_type", length = 20)
    private AssignmentType assignmentType;

    @Column(name = "assigned_at")
    private LocalDateTime assignedAt;

    @Version
    @Column(name = "version", nullable = false)
    private Long version;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    @Column(nullable = false)
    private LocalDateTime updatedAt;

    public Ticket(
            String subject,
            String description,
            TicketCategory category,
            User customer) {
        this.ticketNumber = "TRI-" +
                UUID.randomUUID().toString()
                        .substring(0, 8).toUpperCase();

        this.subject = subject;
        this.description = description;
        this.category = category;
        this.customer = customer;
        this.status = TicketStatus.OPEN;
        this.createdAt = LocalDateTime.now();
        this.updatedAt = this.createdAt;
    }

    public boolean assignAgent(
            AgentProfile agent,
            AssignmentType assignmentType) {
        Objects.requireNonNull(
                agent,
                "Agent must not be null");

        Objects.requireNonNull(
                assignmentType,
                "Assignment type must not be null");

        Objects.requireNonNull(
                agent.getId(),
                "Agent profile must be persisted");

        validateAssignableStatus();

        if (this.assignedAgent != null
                && Objects.equals(
                        this.assignedAgent.getId(),
                        agent.getId())) {
            return false;
        }

        LocalDateTime now = LocalDateTime.now();

        this.assignedAgent = agent;
        this.assignmentType = assignmentType;
        this.assignedAt = now;
        this.updatedAt = now;

        return true;
    }

    public boolean unassignAgent() {
        validateAssignableStatus();

        if (this.assignedAgent == null) {
            return false;
        }

        this.assignedAgent = null;
        this.assignmentType = null;
        this.assignedAt = null;
        this.updatedAt = LocalDateTime.now();

        return true;
    }

    public boolean updateStatus(TicketStatus targetStatus) {

        Objects.requireNonNull(
                targetStatus,
                "Target ticket status must not be null");

        // Prevent unnecessary state changes.
        if (this.status == targetStatus) {
            return false;
        }

        // Enforce lifecycle transition rules.
        if (!this.status.canTransitionTo(targetStatus)) {
            throw new IllegalStateException(
                    "Invalid ticket status transition from "
                            + this.status
                            + " to "
                            + targetStatus);
        }

        this.status = targetStatus;
        this.updatedAt = LocalDateTime.now();

        return true;
    }

    public boolean isAssigned() {
        return this.assignedAgent != null;
    }

    public boolean isAssignable() {
        return this.status.isAssignable();
    }

    public boolean isActive() {
        return this.status.isActive();
    }

    public boolean isTerminal() {
        return this.status.isTerminal();
    }

    private void validateAssignableStatus() {
        if (!isAssignable()) {
            throw new IllegalStateException(
                    "Ticket cannot be assigned or unassigned "
                            + "in status: " + this.status);
        }
    }
}
