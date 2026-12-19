
package com.example.triage.support;

import com.example.triage.agent.application.AgentRoutingService;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.support.CandidateAttemptTracker.CandidateAttemptObservation;
import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;
import com.example.triage.ticket.application.IntelligentRoutingService;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.infrastructure.TicketRepository;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CapacityRevalidationInterceptorTest {

        private static final Long AGENT_A_ID = 101L;

        private static final Long AGENT_B_ID = 102L;

        private static final List<TicketStatus> ACTIVE_STATUSES = List.of(
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        TicketStatus.PENDING);

        private TicketRepository ticketRepository;

        private IntelligentRoutingService routingService;

        private CandidateAttemptTracker tracker;

        @BeforeEach
        void setUp() {

                ticketRepository = mock(TicketRepository.class);

                AgentRoutingService agentRoutingService = mock(AgentRoutingService.class);

                routingService = spy(
                                new IntelligentRoutingService(
                                                agentRoutingService,
                                                ticketRepository));

                tracker = new CandidateAttemptTracker();
        }

        // CRI-01: AVAILABLE CAPACITY

        @Test
        void shouldCaptureAvailableCapacity()
                        throws Exception {

                AgentProfile agent = createAgent(
                                AGENT_A_ID,
                                1);

                configureWorkload(AGENT_A_ID, 0L);

                try (var coordinator = createCoordinator()) {

                        installInterceptor(coordinator);

                        var future = coordinator.submit(
                                        Worker.FIRST,
                                        () -> routingService
                                                        .hasRemainingCapacity(agent));

                        assertThat(future.get(10, TimeUnit.SECONDS))
                                        .isTrue();

                        assertThat(tracker.getAttempts(Worker.FIRST))
                                        .containsExactly(
                                                        new CandidateAttemptObservation(
                                                                        Worker.FIRST,
                                                                        1,
                                                                        AGENT_A_ID,
                                                                        true));

                        assertThat(tracker.getTotalAttemptCount())
                                        .isEqualTo(1);

                        verify(ticketRepository)
                                        .countByAssignedAgent_IdAndStatusIn(
                                                        AGENT_A_ID,
                                                        ACTIVE_STATUSES);
                }
        }

        // CRI-02: EXHAUSTED CAPACITY

        @Test
        void shouldCaptureExhaustedCapacity()
                        throws Exception {

                AgentProfile agent = createAgent(
                                AGENT_A_ID,
                                1);

                configureWorkload(AGENT_A_ID, 1L);

                try (var coordinator = createCoordinator()) {

                        installInterceptor(coordinator);

                        var future = coordinator.submit(
                                        Worker.SECOND,
                                        () -> routingService
                                                        .hasRemainingCapacity(agent));

                        assertThat(future.get(10, TimeUnit.SECONDS))
                                        .isFalse();

                        assertThat(tracker.getAttempts(Worker.SECOND))
                                        .containsExactly(
                                                        new CandidateAttemptObservation(
                                                                        Worker.SECOND,
                                                                        1,
                                                                        AGENT_A_ID,
                                                                        false));

                        verify(ticketRepository)
                                        .countByAssignedAgent_IdAndStatusIn(
                                                        AGENT_A_ID,
                                                        ACTIVE_STATUSES);
                }
        }

        // CRI-03: FALLBACK CAPACITY CHECK SEQUENCE

        @Test
        void shouldCaptureFallbackAttemptSequence()
                        throws Exception {

                AgentProfile agentA = createAgent(
                                AGENT_A_ID,
                                1);

                AgentProfile agentB = createAgent(
                                AGENT_B_ID,
                                2);

                configureWorkload(AGENT_A_ID, 1L);
                configureWorkload(AGENT_B_ID, 0L);

                try (var coordinator = createCoordinator()) {

                        installInterceptor(coordinator);

                        var future = coordinator.submit(
                                        Worker.SECOND,
                                        () -> List.of(
                                                        routingService
                                                                        .hasRemainingCapacity(agentA),

                                                        routingService
                                                                        .hasRemainingCapacity(agentB)));

                        assertThat(future.get(10, TimeUnit.SECONDS))
                                        .containsExactly(false, true);

                        assertThat(tracker.getAttempts(Worker.SECOND))
                                        .containsExactly(
                                                        new CandidateAttemptObservation(
                                                                        Worker.SECOND,
                                                                        1,
                                                                        AGENT_A_ID,
                                                                        false),

                                                        new CandidateAttemptObservation(
                                                                        Worker.SECOND,
                                                                        2,
                                                                        AGENT_B_ID,
                                                                        true));

                        assertThat(tracker.getTotalAttemptCount())
                                        .isEqualTo(2);
                }
        }

        // CRI-04: INDEPENDENT WORKER OBSERVATIONS

        @Test
        void shouldPreserveIndependentWorkerObservations()
                        throws Exception {

                AgentProfile agentA = createAgent(
                                AGENT_A_ID,
                                1);

                AgentProfile agentB = createAgent(
                                AGENT_B_ID,
                                2);

                configureWorkload(AGENT_A_ID, 0L);
                configureWorkload(AGENT_B_ID, 2L);

                try (var coordinator = createCoordinator()) {

                        installInterceptor(coordinator);

                        var firstFuture = coordinator.submit(
                                        Worker.FIRST,
                                        () -> routingService
                                                        .hasRemainingCapacity(agentA));

                        var secondFuture = coordinator.submit(
                                        Worker.SECOND,
                                        () -> routingService
                                                        .hasRemainingCapacity(agentB));

                        var results = coordinator.awaitResults(
                                        firstFuture,
                                        secondFuture);

                        assertThat(results.first())
                                        .isTrue();

                        assertThat(results.second())
                                        .isFalse();

                        assertThat(tracker.getAttempts(Worker.FIRST))
                                        .containsExactly(
                                                        new CandidateAttemptObservation(
                                                                        Worker.FIRST,
                                                                        1,
                                                                        AGENT_A_ID,
                                                                        true));

                        assertThat(tracker.getAttempts(Worker.SECOND))
                                        .containsExactly(
                                                        new CandidateAttemptObservation(
                                                                        Worker.SECOND,
                                                                        1,
                                                                        AGENT_B_ID,
                                                                        false));

                        assertThat(tracker.getTotalAttemptCount())
                                        .isEqualTo(2);
                }
        }

        // CRI-05: REAL METHOD EXCEPTION PROPAGATION

        @Test
        void shouldPreserveProductionExceptions() {

                AgentProfile agent = createAgent(
                                AGENT_A_ID,
                                1);

                IllegalStateException expectedException = new IllegalStateException(
                                "Workload query failed");

                when(ticketRepository
                                .countByAssignedAgent_IdAndStatusIn(
                                                AGENT_A_ID,
                                                ACTIVE_STATUSES))
                                .thenThrow(expectedException);

                try (var coordinator = createCoordinator()) {

                        installInterceptor(coordinator);

                        var future = coordinator.submit(
                                        Worker.FIRST,
                                        () -> routingService
                                                        .hasRemainingCapacity(agent));

                        assertThatThrownBy(
                                        () -> future.get(
                                                        10,
                                                        TimeUnit.SECONDS))
                                        .isInstanceOf(ExecutionException.class)
                                        .hasCause(expectedException);

                        assertThat(tracker.getTotalAttemptCount())
                                        .isZero();
                }
        }

        // CRI-06: UNREGISTERED WORKER

        @Test
        void shouldRejectUnregisteredWorker() {

                AgentProfile agent = createAgent(
                                AGENT_A_ID,
                                1);

                try (var coordinator = createCoordinator()) {

                        installInterceptor(coordinator);

                        assertThatThrownBy(
                                        () -> routingService
                                                        .hasRemainingCapacity(agent))
                                        .isInstanceOf(IllegalStateException.class)
                                        .hasMessageContaining(
                                                        "not a registered routing test worker");

                        assertThat(tracker.getTotalAttemptCount())
                                        .isZero();
                }
        }

        // CRI-07: CONSTRUCTOR VALIDATION

        @Test
        void shouldRejectNullDependencies() {

                try (var coordinator = createCoordinator()) {

                        assertThatThrownBy(
                                        () -> new CapacityRevalidationInterceptor(
                                                        null,
                                                        coordinator,
                                                        tracker))
                                        .isInstanceOf(NullPointerException.class)
                                        .hasMessage(
                                                        "Routing service must not be null");

                        assertThatThrownBy(
                                        () -> new CapacityRevalidationInterceptor(
                                                        routingService,
                                                        null,
                                                        tracker))
                                        .isInstanceOf(NullPointerException.class)
                                        .hasMessage(
                                                        "Coordinator must not be null");

                        assertThatThrownBy(
                                        () -> new CapacityRevalidationInterceptor(
                                                        routingService,
                                                        coordinator,
                                                        null))
                                        .isInstanceOf(NullPointerException.class)
                                        .hasMessage(
                                                        "Attempt tracker must not be null");
                }
        }

        // TEST HELPERS

        private RoutingConcurrencyCoordinator createCoordinator() {

                return new RoutingConcurrencyCoordinator(
                                Duration.ofSeconds(10));
        }

        private void installInterceptor(
                        RoutingConcurrencyCoordinator coordinator) {

                new CapacityRevalidationInterceptor(
                                routingService,
                                coordinator,
                                tracker)
                                .interceptCapacityChecks();
        }

        private AgentProfile createAgent(
                        Long agentId,
                        int maxActiveTickets) {

                AgentProfile agent = mock(AgentProfile.class);

                when(agent.getId())
                                .thenReturn(agentId);

                when(agent.getMaxActiveTickets())
                                .thenReturn(maxActiveTickets);

                return agent;
        }

        private void configureWorkload(
                        Long agentId,
                        long activeTickets) {

                when(ticketRepository
                                .countByAssignedAgent_IdAndStatusIn(
                                                agentId,
                                                ACTIVE_STATUSES))
                                .thenReturn(activeTickets);
        }
}
