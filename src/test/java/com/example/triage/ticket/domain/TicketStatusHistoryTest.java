
package com.example.triage.ticket.domain;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static com.example.triage.ticket.domain.TicketStatus.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TicketStatusHistoryTest {

    private Ticket ticket;
    private User agent;

    @BeforeEach
    void setUp() {

        User customer = new User(
                "Test Customer",
                "customer@example.test",
                "test-password-hash",
                Role.CUSTOMER);

        agent = new User(
                "Test Agent",
                "agent@example.test",
                "test-password-hash",
                Role.AGENT);

        ticket = new Ticket(
                "Status history test",
                "Testing status history",
                TicketCategory.TECHNICAL_SUPPORT,
                customer);

        ticket.updateStatus(IN_PROGRESS);
    }

    private TicketStatusHistory createHistory(String reason) {

        return new TicketStatusHistory(
                ticket,
                OPEN,
                IN_PROGRESS,
                agent,
                reason);
    }

    @Test
    void shouldCreateValidStatusHistory() {

        LocalDateTime beforeCreation = LocalDateTime.now();

        TicketStatusHistory history = createHistory("Started investigating");

        assertThat(history.getTicket()).isSameAs(ticket);
        assertThat(history.getPreviousStatus()).isEqualTo(OPEN);
        assertThat(history.getNewStatus()).isEqualTo(IN_PROGRESS);
        assertThat(history.getPerformedBy()).isSameAs(agent);

        assertThat(history.getReason())
                .isEqualTo("Started investigating");

        assertThat(history.getCreatedAt())
                .isAfterOrEqualTo(beforeCreation);
    }

    @Test
    void shouldTrimReason() {

        TicketStatusHistory history = createHistory("  Started working  ");

        assertThat(history.getReason())
                .isEqualTo("Started working");
    }

    @Test
    void shouldRejectNullTicket() {

        assertThatThrownBy(() -> new TicketStatusHistory(
                null,
                OPEN,
                IN_PROGRESS,
                agent,
                "Started working"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldRejectNullPreviousStatus() {

        assertThatThrownBy(() -> new TicketStatusHistory(
                ticket,
                null,
                IN_PROGRESS,
                agent,
                "Started working"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldRejectNullNewStatus() {

        assertThatThrownBy(() -> new TicketStatusHistory(
                ticket,
                OPEN,
                null,
                agent,
                "Started working"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldRejectNullActor() {

        assertThatThrownBy(() -> new TicketStatusHistory(
                ticket,
                OPEN,
                IN_PROGRESS,
                null,
                "Started working"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldRejectSameStatusHistory() {

        assertThatThrownBy(() -> new TicketStatusHistory(
                ticket,
                IN_PROGRESS,
                IN_PROGRESS,
                agent,
                "Duplicate status"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Invalid status history transition");
    }

    @Test
    void shouldRejectInvalidTransition() {

        assertThatThrownBy(() -> new TicketStatusHistory(
                ticket,
                CLOSED,
                IN_PROGRESS,
                agent,
                "Invalid reopening"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Invalid status history transition");
    }

    @Test
    void shouldRejectMismatchedTicketStatus() {

        assertThatThrownBy(() -> new TicketStatusHistory(
                ticket,
                IN_PROGRESS,
                PENDING,
                agent,
                "Waiting for customer"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Ticket status must match");
    }

    @Test
    void shouldRejectNullReason() {

        assertThatThrownBy(() -> createHistory(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Status change reason is required");
    }

    @Test
    void shouldRejectBlankReason() {

        assertThatThrownBy(() -> createHistory("   "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Status change reason is required");
    }

    @Test
    void shouldRejectReasonExceedingMaximumLength() {

        assertThatThrownBy(() -> createHistory("A".repeat(501)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("500 characters");
    }

    @Test
    void shouldAcceptMaximumReasonLength() {

        TicketStatusHistory history = createHistory("A".repeat(500));

        assertThat(history.getReason()).hasSize(500);
    }
}
