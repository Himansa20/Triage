
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import com.example.triage.ticket.application.TicketAssignmentService;

import com.example.triage.ticket.api.dto.TicketAssignmentResponse;

import com.example.triage.ticket.domain.AssignmentType;

import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;

class ControlledAssignmentExecutorTest {

        private static final Long TICKET_A_ID = 101L;
        private static final Long TICKET_B_ID = 102L;

        private static final Long AGENT_A_ID = 201L;
        private static final Long AGENT_B_ID = 202L;

        private static final long TIMEOUT_SECONDS = 5;

        private TicketAssignmentResponse successfulResponse(
                        Long ticketId,
                        Long agentId) {

                TicketAssignmentResponse response = mock(TicketAssignmentResponse.class);

                when(response.ticketId())
                                .thenReturn(ticketId);

                when(response.assigned())
                                .thenReturn(true);

                when(response.changed())
                                .thenReturn(true);

                when(response.assignedAgentId())
                                .thenReturn(agentId);

                when(response.assignmentType())
                                .thenReturn(AssignmentType.AUTOMATIC);

                return response;
        }

        @Test
        void shouldExecuteFirstWorkerAndSignalCompletion()
                        throws Exception {

                var service = mock(
                                TicketAssignmentService.class);

                var expectedResponse = successfulResponse(
                                TICKET_A_ID,
                                AGENT_A_ID);

                when(service.autoAssign(
                                TICKET_A_ID,
                                null))
                                .thenReturn(expectedResponse);

                try (var coordinator = new RoutingConcurrencyCoordinator()) {

                        var executor = new ControlledAssignmentExecutor(
                                        service,
                                        coordinator);

                        var future = executor.submitFirst(
                                        TICKET_A_ID,
                                        AGENT_A_ID);

                        var response = future.get(
                                        TIMEOUT_SECONDS,
                                        TimeUnit.SECONDS);

                        assertThat(response)
                                        .isSameAs(expectedResponse);

                        assertThat(coordinator
                                        .isFirstAssignmentCompleted())
                                        .isTrue();

                        verify(service).autoAssign(
                                        TICKET_A_ID,
                                        null);
                }
        }

        @Test
        void shouldExecuteSecondWorker()
                        throws Exception {

                var service = mock(
                                TicketAssignmentService.class);

                var expectedResponse = successfulResponse(
                                TICKET_B_ID,
                                AGENT_B_ID);

                try (var coordinator = new RoutingConcurrencyCoordinator()) {

                        when(service.autoAssign(
                                        TICKET_B_ID,
                                        null))
                                        .thenAnswer(invocation -> {

                                                assertThat(
                                                                coordinator.getCurrentWorker())
                                                                .isEqualTo(Worker.SECOND);

                                                return expectedResponse;
                                        });

                        var executor = new ControlledAssignmentExecutor(
                                        service,
                                        coordinator);

                        var response = executor
                                        .submitSecond(TICKET_B_ID)
                                        .get(
                                                        TIMEOUT_SECONDS,
                                                        TimeUnit.SECONDS);

                        assertThat(response)
                                        .isSameAs(expectedResponse);

                        assertThat(coordinator
                                        .isFirstAssignmentCompleted())
                                        .isFalse();

                        verify(service).autoAssign(
                                        TICKET_B_ID,
                                        null);
                }
        }

        @Test
        void shouldNotSignalWhenFirstAssignmentFails() {

                var service = mock(
                                TicketAssignmentService.class);

                var failedResponse = mock(TicketAssignmentResponse.class);

                when(failedResponse.ticketId())
                                .thenReturn(TICKET_A_ID);

                when(failedResponse.assigned())
                                .thenReturn(false);

                when(failedResponse.changed())
                                .thenReturn(false);

                when(service.autoAssign(
                                TICKET_A_ID,
                                null))
                                .thenReturn(failedResponse);

                try (var coordinator = new RoutingConcurrencyCoordinator()) {

                        var executor = new ControlledAssignmentExecutor(
                                        service,
                                        coordinator);

                        var future = executor.submitFirst(
                                        TICKET_A_ID,
                                        AGENT_A_ID);

                        assertThatThrownBy(() -> future.get(
                                        TIMEOUT_SECONDS,
                                        TimeUnit.SECONDS))
                                        .isInstanceOf(ExecutionException.class)
                                        .hasCauseInstanceOf(
                                                        IllegalStateException.class);

                        assertThat(coordinator
                                        .isFirstAssignmentCompleted())
                                        .isFalse();
                }
        }

        @Test
        void shouldNotSignalWhenUnexpectedAgentIsAssigned() {

                var service = mock(
                                TicketAssignmentService.class);

                var unexpectedResponse = successfulResponse(
                                TICKET_A_ID,
                                AGENT_B_ID);

                when(service.autoAssign(
                                TICKET_A_ID,
                                null))
                                .thenReturn(unexpectedResponse);

                try (var coordinator = new RoutingConcurrencyCoordinator()) {

                        var executor = new ControlledAssignmentExecutor(
                                        service,
                                        coordinator);

                        var future = executor.submitFirst(
                                        TICKET_A_ID,
                                        AGENT_A_ID);

                        assertThatThrownBy(() -> future.get(
                                        TIMEOUT_SECONDS,
                                        TimeUnit.SECONDS))
                                        .isInstanceOf(ExecutionException.class)
                                        .hasCauseInstanceOf(
                                                        IllegalStateException.class);

                        assertThat(coordinator
                                        .isFirstAssignmentCompleted())
                                        .isFalse();
                }
        }

        @Test
        void shouldNotSignalWhenServiceThrowsException() {

                var service = mock(
                                TicketAssignmentService.class);

                when(service.autoAssign(
                                TICKET_A_ID,
                                null))
                                .thenThrow(
                                                new IllegalStateException(
                                                                "Assignment transaction failed"));

                try (var coordinator = new RoutingConcurrencyCoordinator()) {

                        var executor = new ControlledAssignmentExecutor(
                                        service,
                                        coordinator);

                        var future = executor.submitFirst(
                                        TICKET_A_ID,
                                        AGENT_A_ID);

                        assertThatThrownBy(() -> future.get(
                                        TIMEOUT_SECONDS,
                                        TimeUnit.SECONDS))
                                        .isInstanceOf(ExecutionException.class)
                                        .hasCauseInstanceOf(
                                                        IllegalStateException.class);

                        assertThat(coordinator
                                        .isFirstAssignmentCompleted())
                                        .isFalse();
                }
        }

        @Test
        void shouldRejectInvalidIdentifiers() {

                var service = mock(
                                TicketAssignmentService.class);

                try (var coordinator = new RoutingConcurrencyCoordinator()) {

                        var executor = new ControlledAssignmentExecutor(
                                        service,
                                        coordinator);

                        assertThatThrownBy(() -> executor.submitFirst(
                                        null,
                                        AGENT_A_ID))
                                        .isInstanceOf(
                                                        IllegalArgumentException.class);

                        assertThatThrownBy(() -> executor.submitFirst(
                                        TICKET_A_ID,
                                        0L))
                                        .isInstanceOf(
                                                        IllegalArgumentException.class);

                        assertThatThrownBy(() -> executor.submitSecond(-1L))
                                        .isInstanceOf(
                                                        IllegalArgumentException.class);
                }
        }
}
