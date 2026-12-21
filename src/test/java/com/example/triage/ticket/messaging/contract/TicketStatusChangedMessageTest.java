
package com.example.triage.ticket.messaging.contract;

import com.example.triage.ticket.domain.TicketStatus;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TicketStatusChangedMessageTest {

    private static final Long TICKET_ID = 101L;
    private static final String TICKET_NUMBER = "TKT-101";
    private static final Long USER_ID = 5L;
    private static final Long AGENT_ID = 3L;
    private static final Long HISTORY_ID = 201L;

    private TicketStatusChangedMessage createMessage(
            Long ticketId,
            String ticketNumber,
            TicketStatus previousStatus,
            TicketStatus newStatus,
            Long performedByUserId,
            Long assignedAgentId,
            Long statusHistoryId) {

        return new TicketStatusChangedMessage(
                ticketId,
                ticketNumber,
                previousStatus,
                newStatus,
                performedByUserId,
                assignedAgentId,
                statusHistoryId);
    }

    // TSCM-01
    @Test
    void shouldCreateValidStatusChangedMessage() {

        TicketStatusChangedMessage message = createMessage(
                TICKET_ID,
                TICKET_NUMBER,
                TicketStatus.OPEN,
                TicketStatus.IN_PROGRESS,
                USER_ID,
                AGENT_ID,
                HISTORY_ID);

        assertAll(
                () -> assertEquals(TICKET_ID, message.ticketId()),
                () -> assertEquals(
                        TICKET_NUMBER,
                        message.ticketNumber()),
                () -> assertEquals(
                        TicketStatus.OPEN,
                        message.previousStatus()),
                () -> assertEquals(
                        TicketStatus.IN_PROGRESS,
                        message.newStatus()),
                () -> assertEquals(
                        USER_ID,
                        message.performedByUserId()),
                () -> assertEquals(
                        AGENT_ID,
                        message.assignedAgentId()),
                () -> assertEquals(
                        HISTORY_ID,
                        message.statusHistoryId()));
    }

    // TSCM-02
    @Test
    void shouldAcceptUnassignedTicket() {

        TicketStatusChangedMessage message = createMessage(
                TICKET_ID,
                TICKET_NUMBER,
                TicketStatus.OPEN,
                TicketStatus.IN_PROGRESS,
                USER_ID,
                null,
                HISTORY_ID);

        assertNull(message.assignedAgentId());
    }

    // TSCM-03
    @Test
    void shouldRejectNullTicketId() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> createMessage(
                        null,
                        TICKET_NUMBER,
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Ticket ID must not be null",
                exception.getMessage());
    }

    // TSCM-04
    @Test
    void shouldRejectZeroTicketId() {

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> createMessage(
                        0L,
                        TICKET_NUMBER,
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Ticket ID must be positive",
                exception.getMessage());
    }

    // TSCM-05
    @Test
    void shouldRejectNegativeTicketId() {

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> createMessage(
                        -1L,
                        TICKET_NUMBER,
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Ticket ID must be positive",
                exception.getMessage());
    }

    // TSCM-06
    @Test
    void shouldRejectNullTicketNumber() {

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> createMessage(
                        TICKET_ID,
                        null,
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Ticket number is required",
                exception.getMessage());
    }

    // TSCM-07
    @Test
    void shouldRejectBlankTicketNumber() {

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> createMessage(
                        TICKET_ID,
                        "   ",
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Ticket number is required",
                exception.getMessage());
    }

    // TSCM-08
    @Test
    void shouldRejectNullPreviousStatus() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> createMessage(
                        TICKET_ID,
                        TICKET_NUMBER,
                        null,
                        TicketStatus.IN_PROGRESS,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Previous status must not be null",
                exception.getMessage());
    }

    // TSCM-09
    @Test
    void shouldRejectNullNewStatus() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> createMessage(
                        TICKET_ID,
                        TICKET_NUMBER,
                        TicketStatus.OPEN,
                        null,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "New status must not be null",
                exception.getMessage());
    }

    // TSCM-10
    @Test
    void shouldRejectNullPerformedByUserId() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> createMessage(
                        TICKET_ID,
                        TICKET_NUMBER,
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        null,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Performed-by user ID must not be null",
                exception.getMessage());
    }

    // TSCM-11
    @Test
    void shouldRejectNonPositivePerformedByUserId() {

        for (long invalidId : new long[] { 0L, -1L }) {

            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> createMessage(
                            TICKET_ID,
                            TICKET_NUMBER,
                            TicketStatus.OPEN,
                            TicketStatus.IN_PROGRESS,
                            invalidId,
                            AGENT_ID,
                            HISTORY_ID));

            assertEquals(
                    "Performed-by user ID must be positive",
                    exception.getMessage());
        }
    }

    // TSCM-12
    @Test
    void shouldRejectNonPositiveAssignedAgentId() {

        for (long invalidId : new long[] { 0L, -1L }) {

            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> createMessage(
                            TICKET_ID,
                            TICKET_NUMBER,
                            TicketStatus.OPEN,
                            TicketStatus.IN_PROGRESS,
                            USER_ID,
                            invalidId,
                            HISTORY_ID));

            assertEquals(
                    "Assigned agent ID must be positive",
                    exception.getMessage());
        }
    }

    // TSCM-13
    @Test
    void shouldRejectNullStatusHistoryId() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> createMessage(
                        TICKET_ID,
                        TICKET_NUMBER,
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        USER_ID,
                        AGENT_ID,
                        null));

        assertEquals(
                "Status history ID must not be null",
                exception.getMessage());
    }

    // TSCM-14
    @Test
    void shouldRejectNonPositiveStatusHistoryId() {

        for (long invalidId : new long[] { 0L, -1L }) {

            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> createMessage(
                            TICKET_ID,
                            TICKET_NUMBER,
                            TicketStatus.OPEN,
                            TicketStatus.IN_PROGRESS,
                            USER_ID,
                            AGENT_ID,
                            invalidId));

            assertEquals(
                    "Status history ID must be positive",
                    exception.getMessage());
        }
    }

    // TSCM-15
    @Test
    void shouldRejectSameStatusTransition() {

        for (TicketStatus status : TicketStatus.values()) {

            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> createMessage(
                            TICKET_ID,
                            TICKET_NUMBER,
                            status,
                            status,
                            USER_ID,
                            AGENT_ID,
                            HISTORY_ID));

            assertEquals(
                    "Invalid lifecycle message transition from "
                            + status + " to " + status,
                    exception.getMessage());
        }
    }

    // TSCM-16
    @Test
    void shouldRejectInvalidStatusTransition() {

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> createMessage(
                        TICKET_ID,
                        TICKET_NUMBER,
                        TicketStatus.OPEN,
                        TicketStatus.CLOSED,
                        USER_ID,
                        AGENT_ID,
                        HISTORY_ID));

        assertEquals(
                "Invalid lifecycle message transition from OPEN to CLOSED",
                exception.getMessage());
    }

    // TSCM-17
    @Test
    void shouldRejectTransitionsFromClosedStatus() {

        for (TicketStatus target : TicketStatus.values()) {

            if (target == TicketStatus.CLOSED) {
                continue;
            }

            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> createMessage(
                            TICKET_ID,
                            TICKET_NUMBER,
                            TicketStatus.CLOSED,
                            target,
                            USER_ID,
                            AGENT_ID,
                            HISTORY_ID));

            assertEquals(
                    "Invalid lifecycle message transition from CLOSED to "
                            + target,
                    exception.getMessage());
        }
    }

    // TSCM-18
    @Test
    void shouldAcceptAllValidLifecycleTransitions() {

        TicketStatus[][] transitions = {
                { TicketStatus.OPEN, TicketStatus.IN_PROGRESS },
                { TicketStatus.IN_PROGRESS, TicketStatus.PENDING },
                { TicketStatus.IN_PROGRESS, TicketStatus.RESOLVED },
                { TicketStatus.PENDING, TicketStatus.IN_PROGRESS },
                { TicketStatus.RESOLVED, TicketStatus.IN_PROGRESS },
                { TicketStatus.RESOLVED, TicketStatus.CLOSED }
        };

        for (TicketStatus[] transition : transitions) {

            TicketStatusChangedMessage message = assertDoesNotThrow(
                    () -> createMessage(
                            TICKET_ID,
                            TICKET_NUMBER,
                            transition[0],
                            transition[1],
                            USER_ID,
                            AGENT_ID,
                            HISTORY_ID));

            assertAll(
                    () -> assertEquals(
                            transition[0],
                            message.previousStatus()),
                    () -> assertEquals(
                            transition[1],
                            message.newStatus()));
        }
    }
}
