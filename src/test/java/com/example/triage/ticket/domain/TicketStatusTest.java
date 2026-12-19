
package com.example.triage.ticket.domain;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static com.example.triage.ticket.domain.TicketStatus.*;
import static org.assertj.core.api.Assertions.assertThat;

class TicketStatusTest {

    @Test
    void shouldContainAllLifecycleStatuses() {

        assertThat(TicketStatus.values())
                .containsExactly(
                        OPEN,
                        IN_PROGRESS,
                        PENDING,
                        RESOLVED,
                        CLOSED);
    }

    @Test
    void shouldReturnCorrectActiveStatuses() {

        assertThat(TicketStatus.activeStatuses())
                .containsExactly(
                        OPEN,
                        IN_PROGRESS,
                        PENDING);
    }

    @Test
    void shouldIdentifyActiveStatuses() {

        assertThat(OPEN.isActive()).isTrue();
        assertThat(IN_PROGRESS.isActive()).isTrue();
        assertThat(PENDING.isActive()).isTrue();

        assertThat(RESOLVED.isActive()).isFalse();
        assertThat(CLOSED.isActive()).isFalse();
    }

    @Test
    void shouldIdentifyAssignableStatuses() {

        assertThat(OPEN.isAssignable()).isTrue();
        assertThat(IN_PROGRESS.isAssignable()).isTrue();
        assertThat(PENDING.isAssignable()).isTrue();

        assertThat(RESOLVED.isAssignable()).isFalse();
        assertThat(CLOSED.isAssignable()).isFalse();
    }

    @Test
    void shouldIdentifyClosedAsOnlyTerminalStatus() {

        for (TicketStatus status : TicketStatus.values()) {

            assertThat(status.isTerminal())
                    .isEqualTo(status == CLOSED);
        }
    }

    @Test
    void shouldEnforceCompleteTransitionMatrix() {

        Map<TicketStatus, Set<TicketStatus>> allowed = Map.of(
                OPEN, Set.of(IN_PROGRESS),
                IN_PROGRESS, Set.of(PENDING, RESOLVED),
                PENDING, Set.of(IN_PROGRESS),
                RESOLVED, Set.of(IN_PROGRESS, CLOSED),
                CLOSED, Set.of());

        for (TicketStatus source : TicketStatus.values()) {

            for (TicketStatus target : TicketStatus.values()) {

                assertThat(source.canTransitionTo(target))
                        .as("%s -> %s", source, target)
                        .isEqualTo(
                                allowed.get(source).contains(target));
            }
        }
    }

    @Test
    void shouldRejectNullTargetStatus() {

        for (TicketStatus status : TicketStatus.values()) {

            assertThat(status.canTransitionTo(null))
                    .isFalse();
        }
    }

    @Test
    void shouldRejectSameStatusAsActualTransition() {

        for (TicketStatus status : TicketStatus.values()) {

            assertThat(status.canTransitionTo(status))
                    .isFalse();
        }
    }
}
