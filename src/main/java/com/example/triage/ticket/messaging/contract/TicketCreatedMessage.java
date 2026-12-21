
package com.example.triage.ticket.messaging.contract;

import java.util.Objects;

public record TicketCreatedMessage(

        Long ticketId) {

    public TicketCreatedMessage {

        Objects.requireNonNull(
                ticketId,
                "Ticket ID must not be null");

        if (ticketId <= 0) {

            throw new IllegalArgumentException(
                    "Ticket ID must be positive");
        }
    }
}
