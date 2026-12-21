
package com.example.triage.ticket.messaging.contract;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TicketCreatedMessageTest {

        // TCM-01
        @Test
        void shouldCreateValidTicketCreatedMessage() {

                TicketCreatedMessage message = new TicketCreatedMessage(101L);

                assertEquals(101L, message.ticketId());
        }

        // TCM-02
        @Test
        void shouldRejectNullTicketId() {

                NullPointerException exception = assertThrows(
                                NullPointerException.class,
                                () -> new TicketCreatedMessage(null));

                assertEquals(
                                "Ticket ID must not be null",
                                exception.getMessage());
        }

        // TCM-03
        @Test
        void shouldRejectZeroTicketId() {

                IllegalArgumentException exception = assertThrows(
                                IllegalArgumentException.class,
                                () -> new TicketCreatedMessage(0L));

                assertEquals(
                                "Ticket ID must be positive",
                                exception.getMessage());
        }

        // TCM-04
        @Test
        void shouldRejectNegativeTicketId() {

                IllegalArgumentException exception = assertThrows(
                                IllegalArgumentException.class,
                                () -> new TicketCreatedMessage(-1L));

                assertEquals(
                                "Ticket ID must be positive",
                                exception.getMessage());
        }
}
