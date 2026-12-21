
package com.example.triage.ticket.messaging.contract;

import com.example.triage.ticket.domain.TicketStatus;

import java.util.Objects;

public record TicketStatusChangedMessage(

        Long ticketId,

        String ticketNumber,

        TicketStatus previousStatus,

        TicketStatus newStatus,

        Long performedByUserId,

        Long assignedAgentId,

        Long statusHistoryId) {

    public TicketStatusChangedMessage {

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

        if (ticketNumber == null || ticketNumber.isBlank()) {

            throw new IllegalArgumentException(
                    "Ticket number is required");
        }

        if (!previousStatus.canTransitionTo(newStatus)) {

            throw new IllegalArgumentException(
                    "Invalid lifecycle message transition from "
                            + previousStatus
                            + " to "
                            + newStatus);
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
