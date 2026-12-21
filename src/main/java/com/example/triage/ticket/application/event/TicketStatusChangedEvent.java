
package com.example.triage.ticket.application.event;

import com.example.triage.ticket.domain.TicketStatus;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Objects;

public record TicketStatusChangedEvent(

                Long ticketId,

                String ticketNumber,

                TicketStatus previousStatus,

                TicketStatus newStatus,

                Long performedByUserId,

                Long assignedAgentId,

                Long statusHistoryId,

                String reason,

                LocalDateTime occurredAt,

                Instant eventOccurredAt) {

        // Backward-compatible constructor
        public TicketStatusChangedEvent(
                        Long ticketId,
                        String ticketNumber,
                        TicketStatus previousStatus,
                        TicketStatus newStatus,
                        Long performedByUserId,
                        Long assignedAgentId,
                        Long statusHistoryId,
                        String reason,
                        LocalDateTime occurredAt) {

                this(
                                ticketId,
                                ticketNumber,
                                previousStatus,
                                newStatus,
                                performedByUserId,
                                assignedAgentId,
                                statusHistoryId,
                                reason,
                                occurredAt,
                                Instant.now());
        }

        public TicketStatusChangedEvent {

                requirePositiveId(
                                ticketId,
                                "Ticket ID");

                requirePositiveId(
                                performedByUserId,
                                "Performed-by user ID");

                requirePositiveId(
                                statusHistoryId,
                                "Status history ID");

                if (assignedAgentId != null) {

                        requirePositiveId(
                                        assignedAgentId,
                                        "Assigned agent ID");
                }

                Objects.requireNonNull(
                                previousStatus,
                                "Previous status must not be null");

                Objects.requireNonNull(
                                newStatus,
                                "New status must not be null");

                Objects.requireNonNull(
                                occurredAt,
                                "Occurrence time must not be null");

                Objects.requireNonNull(
                                eventOccurredAt,
                                "Event occurrence time must not be null");

                if (ticketNumber == null || ticketNumber.isBlank()) {

                        throw new IllegalArgumentException(
                                        "Ticket number is required");
                }

                if (!previousStatus.canTransitionTo(newStatus)) {

                        throw new IllegalArgumentException(
                                        "Invalid lifecycle event transition from "
                                                        + previousStatus
                                                        + " to "
                                                        + newStatus);
                }

                if (reason == null || reason.isBlank()) {

                        throw new IllegalArgumentException(
                                        "Status change reason is required");
                }

                reason = reason.trim();

                if (reason.length() > 500) {

                        throw new IllegalArgumentException(
                                        "Status change reason must not exceed 500 characters");
                }
        }

        private static void requirePositiveId(
                        Long id,
                        String fieldName) {

                Objects.requireNonNull(
                                id,
                                fieldName + " must not be null");

                if (id <= 0) {

                        throw new IllegalArgumentException(
                                        fieldName + " must be positive");
                }
        }
}
