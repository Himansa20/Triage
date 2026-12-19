
package com.example.triage.ticket.application.event;

import com.example.triage.ticket.domain.TicketStatus;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static com.example.triage.ticket.domain.TicketStatus.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TicketStatusChangedEventTest {

    private static final Long TICKET_ID = 10L;
    private static final String TICKET_NUMBER = "TRI-TEST-001";
    private static final Long ACTOR_ID = 20L;
    private static final Long AGENT_ID = 30L;
    private static final Long HISTORY_ID = 40L;

    private static final String REASON = "Started investigating the ticket";

    private static final LocalDateTime OCCURRED_AT = LocalDateTime.of(2026, 12, 19, 10, 0);

    private TicketStatusChangedEvent createEvent(
            Long ticketId,
            String ticketNumber,
            TicketStatus previousStatus,
            TicketStatus newStatus,
            Long actorId,
            Long agentId,
            Long historyId,
            String reason,
            LocalDateTime occurredAt) {

        return new TicketStatusChangedEvent(
                ticketId,
                ticketNumber,
                previousStatus,
                newStatus,
                actorId,
                agentId,
                historyId,
                reason,
                occurredAt);
    }

    @Test
    void shouldCreateValidEvent() {

        var event = createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                REASON, OCCURRED_AT);

        assertThat(event.ticketId())
                .isEqualTo(TICKET_ID);

        assertThat(event.ticketNumber())
                .isEqualTo(TICKET_NUMBER);

        assertThat(event.previousStatus())
                .isEqualTo(OPEN);

        assertThat(event.newStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(event.performedByUserId())
                .isEqualTo(ACTOR_ID);

        assertThat(event.assignedAgentId())
                .isEqualTo(AGENT_ID);

        assertThat(event.statusHistoryId())
                .isEqualTo(HISTORY_ID);

        assertThat(event.reason())
                .isEqualTo(REASON);

        assertThat(event.occurredAt())
                .isEqualTo(OCCURRED_AT);
    }

    @Test
    void shouldAllowNullAssignedAgentId() {

        var event = createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, null, HISTORY_ID,
                REASON, OCCURRED_AT);

        assertThat(event.assignedAgentId()).isNull();
    }

    @Test
    void shouldRejectNullTicketId() {

        assertThatThrownBy(() -> createEvent(
                null, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                REASON, OCCURRED_AT))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Ticket ID");
    }

    @Test
    void shouldRejectNonPositiveTicketId() {

        for (Long invalidId : new Long[] { 0L, -1L }) {

            assertThatThrownBy(() -> createEvent(
                    invalidId, TICKET_NUMBER,
                    OPEN, IN_PROGRESS,
                    ACTOR_ID, AGENT_ID, HISTORY_ID,
                    REASON, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Ticket ID");
        }
    }

    @Test
    void shouldRejectInvalidActorId() {

        assertThatThrownBy(() -> createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                null, AGENT_ID, HISTORY_ID,
                REASON, OCCURRED_AT))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Performed-by user ID");

        for (Long invalidId : new Long[] { 0L, -1L }) {

            assertThatThrownBy(() -> createEvent(
                    TICKET_ID, TICKET_NUMBER,
                    OPEN, IN_PROGRESS,
                    invalidId, AGENT_ID, HISTORY_ID,
                    REASON, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Performed-by user ID");
        }
    }

    @Test
    void shouldRejectInvalidHistoryId() {

        assertThatThrownBy(() -> createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, null,
                REASON, OCCURRED_AT))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Status history ID");

        for (Long invalidId : new Long[] { 0L, -1L }) {

            assertThatThrownBy(() -> createEvent(
                    TICKET_ID, TICKET_NUMBER,
                    OPEN, IN_PROGRESS,
                    ACTOR_ID, AGENT_ID, invalidId,
                    REASON, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Status history ID");
        }
    }

    @Test
    void shouldRejectNonPositiveAssignedAgentId() {

        for (Long invalidId : new Long[] { 0L, -1L }) {

            assertThatThrownBy(() -> createEvent(
                    TICKET_ID, TICKET_NUMBER,
                    OPEN, IN_PROGRESS,
                    ACTOR_ID, invalidId, HISTORY_ID,
                    REASON, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Assigned agent ID");
        }
    }

    @Test
    void shouldRejectInvalidTicketNumber() {

        for (String invalidNumber : new String[] { null, "", "   " }) {

            assertThatThrownBy(() -> createEvent(
                    TICKET_ID, invalidNumber,
                    OPEN, IN_PROGRESS,
                    ACTOR_ID, AGENT_ID, HISTORY_ID,
                    REASON, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Ticket number");
        }
    }

    @Test
    void shouldRejectNullPreviousStatus() {

        assertThatThrownBy(() -> createEvent(
                TICKET_ID, TICKET_NUMBER,
                null, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                REASON, OCCURRED_AT))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Previous status");
    }

    @Test
    void shouldRejectNullNewStatus() {

        assertThatThrownBy(() -> createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, null,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                REASON, OCCURRED_AT))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("New status");
    }

    @Test
    void shouldRejectSameStatusTransition() {

        for (TicketStatus status : TicketStatus.values()) {

            assertThatThrownBy(() -> createEvent(
                    TICKET_ID, TICKET_NUMBER,
                    status, status,
                    ACTOR_ID, AGENT_ID, HISTORY_ID,
                    REASON, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "Invalid lifecycle event transition");
        }
    }

    @Test
    void shouldRejectInvalidStatusTransitions() {

        TicketStatus[][] invalidTransitions = {
                { OPEN, PENDING },
                { OPEN, RESOLVED },
                { OPEN, CLOSED },
                { IN_PROGRESS, OPEN },
                { IN_PROGRESS, CLOSED },
                { PENDING, OPEN },
                { PENDING, RESOLVED },
                { PENDING, CLOSED },
                { RESOLVED, OPEN },
                { RESOLVED, PENDING },
                { CLOSED, OPEN },
                { CLOSED, IN_PROGRESS },
                { CLOSED, PENDING },
                { CLOSED, RESOLVED }
        };

        for (TicketStatus[] transition : invalidTransitions) {

            assertThatThrownBy(() -> createEvent(
                    TICKET_ID, TICKET_NUMBER,
                    transition[0], transition[1],
                    ACTOR_ID, AGENT_ID, HISTORY_ID,
                    REASON, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "Invalid lifecycle event transition");
        }
    }

    @Test
    void shouldAcceptAllValidStatusTransitions() {

        TicketStatus[][] validTransitions = {
                { OPEN, IN_PROGRESS },
                { IN_PROGRESS, PENDING },
                { PENDING, IN_PROGRESS },
                { IN_PROGRESS, RESOLVED },
                { RESOLVED, IN_PROGRESS },
                { RESOLVED, CLOSED }
        };

        for (TicketStatus[] transition : validTransitions) {

            var event = createEvent(
                    TICKET_ID, TICKET_NUMBER,
                    transition[0], transition[1],
                    ACTOR_ID, AGENT_ID, HISTORY_ID,
                    REASON, OCCURRED_AT);

            assertThat(event.previousStatus())
                    .isEqualTo(transition[0]);

            assertThat(event.newStatus())
                    .isEqualTo(transition[1]);
        }
    }

    @Test
    void shouldRejectNullOrBlankReason() {

        for (String invalidReason : new String[] { null, "", "   " }) {

            assertThatThrownBy(() -> createEvent(
                    TICKET_ID, TICKET_NUMBER,
                    OPEN, IN_PROGRESS,
                    ACTOR_ID, AGENT_ID, HISTORY_ID,
                    invalidReason, OCCURRED_AT))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "Status change reason is required");
        }
    }

    @Test
    void shouldTrimReason() {

        var event = createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                "   " + REASON + "   ",
                OCCURRED_AT);

        assertThat(event.reason())
                .isEqualTo(REASON);
    }

    @Test
    void shouldAcceptMaximumLengthReason() {

        String maximumReason = "a".repeat(500);

        var event = createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                maximumReason, OCCURRED_AT);

        assertThat(event.reason()).hasSize(500);
    }

    @Test
    void shouldRejectReasonExceedingMaximumLength() {

        String invalidReason = "a".repeat(501);

        assertThatThrownBy(() -> createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                invalidReason, OCCURRED_AT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("500 characters");
    }

    @Test
    void shouldRejectNullOccurrenceTime() {

        assertThatThrownBy(() -> createEvent(
                TICKET_ID, TICKET_NUMBER,
                OPEN, IN_PROGRESS,
                ACTOR_ID, AGENT_ID, HISTORY_ID,
                REASON, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Occurrence time");
    }
}
