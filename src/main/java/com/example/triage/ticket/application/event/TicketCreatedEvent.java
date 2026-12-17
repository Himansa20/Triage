
package com.example.triage.ticket.application.event;

import java.util.Objects;

public record TicketCreatedEvent(
        Long ticketId) {

    public TicketCreatedEvent {
        Objects.requireNonNull(
                ticketId,
                "Ticket ID must not be null");

        if (ticketId <= 0) {
            throw new IllegalArgumentException(
                    "Ticket ID must be positive");
        }
    }
}
