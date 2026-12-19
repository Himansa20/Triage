
package com.example.triage.ticket.domain;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static com.example.triage.ticket.domain.TicketStatus.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TicketLifecycleTest {

    private Ticket ticket;

    @BeforeEach
    void setUp() {

        User customer = new User(
                "Lifecycle Test Customer",
                "lifecycle@example.test",
                "test-password-hash",
                Role.CUSTOMER);

        ticket = new Ticket(
                "Lifecycle test ticket",
                "Testing ticket lifecycle transitions",
                TicketCategory.TECHNICAL_SUPPORT,
                customer);
    }

    @Test
    void shouldCreateTicketWithOpenStatus() {

        assertThat(ticket.getStatus()).isEqualTo(OPEN);
        assertThat(ticket.isActive()).isTrue();
        assertThat(ticket.isAssignable()).isTrue();
        assertThat(ticket.isTerminal()).isFalse();
        assertThat(ticket.isAssigned()).isFalse();

        assertThat(ticket.getCreatedAt()).isNotNull();
        assertThat(ticket.getUpdatedAt())
                .isEqualTo(ticket.getCreatedAt());
    }

    @Test
    void shouldTransitionFromOpenToInProgress() {

        assertThat(ticket.updateStatus(IN_PROGRESS))
                .isTrue();

        assertThat(ticket.getStatus())
                .isEqualTo(IN_PROGRESS);
    }

    @Test
    void shouldTransitionFromInProgressToPending() {

        ticket.updateStatus(IN_PROGRESS);

        assertThat(ticket.updateStatus(PENDING))
                .isTrue();

        assertThat(ticket.getStatus()).isEqualTo(PENDING);
        assertThat(ticket.isActive()).isTrue();
        assertThat(ticket.isAssignable()).isTrue();
    }

    @Test
    void shouldResumePendingTicket() {

        ticket.updateStatus(IN_PROGRESS);
        ticket.updateStatus(PENDING);

        assertThat(ticket.updateStatus(IN_PROGRESS))
                .isTrue();

        assertThat(ticket.getStatus())
                .isEqualTo(IN_PROGRESS);
    }

    @Test
    void shouldResolveTicket() {

        ticket.updateStatus(IN_PROGRESS);

        assertThat(ticket.updateStatus(RESOLVED))
                .isTrue();

        assertThat(ticket.getStatus()).isEqualTo(RESOLVED);
        assertThat(ticket.isActive()).isFalse();
        assertThat(ticket.isAssignable()).isFalse();
        assertThat(ticket.isTerminal()).isFalse();
    }

    @Test
    void shouldCloseResolvedTicket() {

        ticket.updateStatus(IN_PROGRESS);
        ticket.updateStatus(RESOLVED);

        assertThat(ticket.updateStatus(CLOSED))
                .isTrue();

        assertThat(ticket.getStatus()).isEqualTo(CLOSED);
        assertThat(ticket.isActive()).isFalse();
        assertThat(ticket.isAssignable()).isFalse();
        assertThat(ticket.isTerminal()).isTrue();
    }

    @Test
    void shouldReopenResolvedTicket() {

        ticket.updateStatus(IN_PROGRESS);
        ticket.updateStatus(RESOLVED);

        assertThat(ticket.updateStatus(IN_PROGRESS))
                .isTrue();

        assertThat(ticket.getStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(ticket.isActive()).isTrue();
        assertThat(ticket.isAssignable()).isTrue();
    }

    @Test
    void shouldRejectInvalidTransition() {

        LocalDateTime originalUpdatedAt = ticket.getUpdatedAt();

        assertThatThrownBy(
                () -> ticket.updateStatus(CLOSED))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(
                        "Invalid ticket status transition");

        assertThat(ticket.getStatus()).isEqualTo(OPEN);

        assertThat(ticket.getUpdatedAt())
                .isEqualTo(originalUpdatedAt);
    }

    @Test
    void shouldRejectReopeningClosedTicket() {

        ticket.updateStatus(IN_PROGRESS);
        ticket.updateStatus(RESOLVED);
        ticket.updateStatus(CLOSED);

        LocalDateTime originalUpdatedAt = ticket.getUpdatedAt();

        assertThatThrownBy(
                () -> ticket.updateStatus(IN_PROGRESS))
                .isInstanceOf(IllegalStateException.class);

        assertThat(ticket.getStatus()).isEqualTo(CLOSED);

        assertThat(ticket.getUpdatedAt())
                .isEqualTo(originalUpdatedAt);
    }

    @Test
    void shouldTreatSameStatusAsNoOp() {

        LocalDateTime originalUpdatedAt = ticket.getUpdatedAt();

        assertThat(ticket.updateStatus(OPEN))
                .isFalse();

        assertThat(ticket.getStatus()).isEqualTo(OPEN);

        assertThat(ticket.getUpdatedAt())
                .isEqualTo(originalUpdatedAt);
    }

    @Test
    void shouldRejectNullStatus() {

        LocalDateTime originalUpdatedAt = ticket.getUpdatedAt();

        assertThatThrownBy(
                () -> ticket.updateStatus(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage(
                        "Target ticket status must not be null");

        assertThat(ticket.getStatus()).isEqualTo(OPEN);

        assertThat(ticket.getUpdatedAt())
                .isEqualTo(originalUpdatedAt);
    }

    @Test
    void shouldPreserveCreationTimestamp() {

        LocalDateTime originalCreatedAt = ticket.getCreatedAt();

        LocalDateTime beforeTransition = LocalDateTime.now();

        ticket.updateStatus(IN_PROGRESS);

        assertThat(ticket.getCreatedAt())
                .isEqualTo(originalCreatedAt);

        assertThat(ticket.getUpdatedAt())
                .isAfterOrEqualTo(beforeTransition);
    }

    @Test
    void shouldCompleteFullTicketLifecycle() {

        assertThat(ticket.updateStatus(IN_PROGRESS))
                .isTrue();

        assertThat(ticket.updateStatus(PENDING))
                .isTrue();

        assertThat(ticket.updateStatus(IN_PROGRESS))
                .isTrue();

        assertThat(ticket.updateStatus(RESOLVED))
                .isTrue();

        assertThat(ticket.updateStatus(CLOSED))
                .isTrue();

        assertThat(ticket.getStatus()).isEqualTo(CLOSED);
        assertThat(ticket.isTerminal()).isTrue();
        assertThat(ticket.isActive()).isFalse();
    }

    @Test
    void shouldPreserveUnassignedStateDuringTransitions() {

        ticket.updateStatus(IN_PROGRESS);
        ticket.updateStatus(PENDING);
        ticket.updateStatus(IN_PROGRESS);
        ticket.updateStatus(RESOLVED);
        ticket.updateStatus(CLOSED);

        assertThat(ticket.isAssigned()).isFalse();
        assertThat(ticket.getAssignedAgent()).isNull();
        assertThat(ticket.getAssignmentType()).isNull();
        assertThat(ticket.getAssignedAt()).isNull();
    }
}
