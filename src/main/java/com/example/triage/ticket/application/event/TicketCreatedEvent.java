
package com.example.triage.ticket.application.event;

import java.time.Instant;
import java.util.Objects;

public record TicketCreatedEvent(
        Long ticketId,
        Instant occurredAt) {

    // Backward-compatible constructor
    public TicketCreatedEvent(Long ticketId) {

        this(
                ticketId,
                Instant.now());
    }

    public TicketCreatedEvent {

        Objects.requireNonNull(
                ticketId,
                "Ticket ID must not be null");

        Objects.requireNonNull(
                occurredAt,
                "Occurrence time must not be null");

        if (ticketId <= 0) {

            throw new IllegalArgumentException(
                    "Ticket ID must be positive");
        }
    }
}
