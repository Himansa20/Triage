
package com.example.triage.ticket.domain;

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
@Table(name = "ticket_status_history", indexes = {
        @Index(name = "idx_ticket_status_history_ticket_created", columnList = "ticket_id, created_at, id")
})
public class TicketStatusHistory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "ticket_id", nullable = false, updatable = false)
    private Ticket ticket;

    @Enumerated(EnumType.STRING)
    @Column(name = "previous_status", nullable = false, updatable = false, length = 20)
    private TicketStatus previousStatus;

    @Enumerated(EnumType.STRING)
    @Column(name = "new_status", nullable = false, updatable = false, length = 20)
    private TicketStatus newStatus;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "performed_by_user_id", nullable = false, updatable = false)
    private User performedBy;

    @Column(nullable = false, updatable = false, length = 500)
    private String reason;

    @Column(name = "created_at", nullable = false, updatable = false)
    private LocalDateTime createdAt;

    public TicketStatusHistory(
            Ticket ticket,
            TicketStatus previousStatus,
            TicketStatus newStatus,
            User performedBy,
            String reason) {

        this.ticket = Objects.requireNonNull(
                ticket,
                "Ticket must not be null");

        this.previousStatus = Objects.requireNonNull(
                previousStatus,
                "Previous status must not be null");

        this.newStatus = Objects.requireNonNull(
                newStatus,
                "New status must not be null");

        this.performedBy = Objects.requireNonNull(
                performedBy,
                "Performed by user must not be null");

        if (!previousStatus.canTransitionTo(newStatus)) {

            throw new IllegalArgumentException(
                    "Invalid status history transition from "
                            + previousStatus
                            + " to "
                            + newStatus);
        }

        if (ticket.getStatus() != newStatus) {

            throw new IllegalArgumentException(
                    "Ticket status must match the new status");
        }

        if (reason == null || reason.isBlank()) {

            throw new IllegalArgumentException(
                    "Status change reason is required");
        }

        String normalizedReason = reason.trim();

        if (normalizedReason.length() > 500) {

            throw new IllegalArgumentException(
                    "Status change reason must not exceed 500 characters");
        }

        this.reason = normalizedReason;
        this.createdAt = LocalDateTime.now();
    }
}
