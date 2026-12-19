
package com.example.triage.ticket.application;

import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.support.CandidateAttemptTracker;
import com.example.triage.support.CandidateAttemptTracker.CandidateAttemptObservation;
import com.example.triage.support.CandidateRankingInterceptor;
import com.example.triage.support.CapacityRevalidationInterceptor;
import com.example.triage.support.ControlledAssignmentExecutor;
import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.RoutingConcurrencyCoordinator;
import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;
import com.example.triage.support.TicketAssignmentTestFixtures;
import com.example.triage.support.TicketAssignmentTestFixtures.FallbackScenario;

import com.example.triage.ticket.api.dto.TicketAssignmentResponse;

import com.example.triage.ticket.domain.AssignmentAction;
import com.example.triage.ticket.domain.AssignmentType;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;

import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.example.triage.agent.domain.AgentAvailability;

import org.springframework.transaction.TransactionDefinition;

import java.util.concurrent.atomic.AtomicBoolean;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;
import static org.mockito.Mockito.doAnswer;

class TicketAssignmentFallbackIntegrationTest
                extends PostgreSQLIntegrationTestSupport {

        private static final TicketCategory CATEGORY = TicketCategory.TECHNICAL_SUPPORT;

        @Autowired
        private UserRepository userRepository;

        @Autowired
        private AgentProfileRepository agentProfileRepository;

        @Autowired
        private TicketRepository ticketRepository;

        @Autowired
        private TicketAssignmentHistoryRepository assignmentHistoryRepository;

        @Autowired
        private PasswordEncoder passwordEncoder;

        @Autowired
        private PlatformTransactionManager transactionManager;

        @Autowired
        private DataSource dataSource;

        @Autowired
        private TicketAssignmentService ticketAssignmentService;

        @MockitoSpyBean
        private IntelligentRoutingService intelligentRoutingService;

        private TicketAssignmentTestFixtures fixtures;

        private RoutingConcurrencyCoordinator activeCoordinator;
        @Autowired
        private TicketStatusHistoryRepository ticketStatusHistoryRepository;
        // TEST SETUP

        @BeforeEach
        void setUp() {

                verifyIsolatedDatabase(dataSource);

                fixtures = new TicketAssignmentTestFixtures(
                                userRepository,
                                agentProfileRepository,
                                ticketRepository,
                                assignmentHistoryRepository,
                                passwordEncoder,
                                transactionManager,
                                dataSource, ticketStatusHistoryRepository);

                fixtures.cleanDatabase();
        }

        // SAFE TEST CLEANUP

        @AfterEach
        void tearDown() {

                if (activeCoordinator != null) {

                        activeCoordinator.close();

                        assertThat(activeCoordinator.isExecutorTerminated())
                                        .isTrue();
                }

                if (fixtures != null) {

                        verifyIsolatedDatabase(dataSource);

                        fixtures.cleanDatabase();
                }
        }

        @Test
        void shouldFallbackWhenFirstCandidateBecomesUnavailable() {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                changeStateAfterRanking(scenario, () -> {

                        var agent = agentProfileRepository
                                        .findById(scenario.agentAId())
                                        .orElseThrow();

                        agent.updateAvailability(
                                        AgentAvailability.OFFLINE);

                        agentProfileRepository.saveAndFlush(agent);
                });

                var response = ticketAssignmentService.autoAssign(
                                scenario.ticketAId(),
                                null);

                verifySuccessfulResponse(
                                response,
                                scenario.ticketAId(),
                                scenario.agentBId());

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isZero();

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentBId()))
                                .isEqualTo(1L);

                verifySingleAutomaticHistory(
                                scenario.ticketAId(),
                                scenario.agentBId());

                assertThat(assignmentHistoryRepository.count())
                                .isEqualTo(1L);
        }

        @Test
        void shouldFallbackWhenFirstCandidateBecomesDisabled() {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                changeStateAfterRanking(scenario, () -> {

                        var agent = agentProfileRepository
                                        .findById(scenario.agentAId())
                                        .orElseThrow();

                        var user = agent.getUser();

                        user.disable();

                        userRepository.saveAndFlush(user);
                });

                var response = ticketAssignmentService.autoAssign(
                                scenario.ticketAId(),
                                null);

                verifySuccessfulResponse(
                                response,
                                scenario.ticketAId(),
                                scenario.agentBId());

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isZero();

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentBId()))
                                .isEqualTo(1L);

                verifySingleAutomaticHistory(
                                scenario.ticketAId(),
                                scenario.agentBId());

                assertThat(assignmentHistoryRepository.count())
                                .isEqualTo(1L);
        }

        @Test
        void shouldRemainUnassignedWhenAllCandidatesAreExhausted() {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                Long extraTicketB1 = fixtures.createUnassignedTicket(
                                scenario.customerId(),
                                "AF-05 - Agent B workload 1",
                                CATEGORY);

                Long extraTicketB2 = fixtures.createUnassignedTicket(
                                scenario.customerId(),
                                "AF-05 - Agent B workload 2",
                                CATEGORY);

                changeStateAfterRanking(scenario, () -> {

                        assignFixtureTicket(
                                        scenario.ticketBId(),
                                        scenario.agentAId());

                        assignFixtureTicket(
                                        extraTicketB1,
                                        scenario.agentBId());

                        assignFixtureTicket(
                                        extraTicketB2,
                                        scenario.agentBId());
                });

                var response = ticketAssignmentService.autoAssign(
                                scenario.ticketAId(),
                                null);

                assertThat(response.assigned())
                                .isFalse();

                assertThat(response.changed())
                                .isFalse();

                assertThat(response.assignedAgentId())
                                .isNull();

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isEqualTo(1L);

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentBId()))
                                .isEqualTo(2L);

                assertThat(
                                assignmentHistoryRepository.countByTicket_Id(
                                                scenario.ticketAId()))
                                .isZero();

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(status -> {

                                        var ticket = ticketRepository
                                                        .findById(scenario.ticketAId())
                                                        .orElseThrow();

                                        assertThat(ticket.isAssigned()).isFalse();
                                        assertThat(ticket.getAssignedAgent()).isNull();
                                        assertThat(ticket.getAssignmentType()).isNull();
                                        assertThat(ticket.getAssignedAt()).isNull();
                                });
        }

        @Test
        void shouldPreventConcurrentDuplicateRouting()
                        throws Exception {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                activeCoordinator = new RoutingConcurrencyCoordinator(
                                Duration.ofSeconds(30));

                try (var coordinator = activeCoordinator) {

                        var firstFuture = coordinator.submit(
                                        Worker.FIRST,
                                        () -> {

                                                coordinator.signalRankingCompleted();
                                                coordinator.awaitBothRanked();

                                                return ticketAssignmentService.autoAssign(
                                                                scenario.ticketAId(),
                                                                null);
                                        });

                        var secondFuture = coordinator.submit(
                                        Worker.SECOND,
                                        () -> {

                                                coordinator.signalRankingCompleted();
                                                coordinator.awaitBothRanked();

                                                return ticketAssignmentService.autoAssign(
                                                                scenario.ticketAId(),
                                                                null);
                                        });

                        var results = coordinator.awaitResults(
                                        firstFuture,
                                        secondFuture);

                        var responses = List.of(
                                        results.first(),
                                        results.second());

                        assertThat(responses)
                                        .allMatch(TicketAssignmentResponse::assigned);

                        assertThat(responses.stream()
                                        .filter(TicketAssignmentResponse::changed)
                                        .count())
                                        .isEqualTo(1L);

                        assertThat(responses)
                                        .extracting(
                                                        TicketAssignmentResponse::assignedAgentId)
                                        .containsOnly(scenario.agentAId());
                }

                verifySingleAutomaticHistory(
                                scenario.ticketAId(),
                                scenario.agentAId());

                assertThat(assignmentHistoryRepository.count())
                                .isEqualTo(1L);

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isEqualTo(1L);

                assertThat(activeCoordinator.isExecutorTerminated())
                                .isTrue();
        }

        @Test
        void shouldPreventCapacityOverflowDuringConcurrentRouting()
                        throws Exception {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(status -> {

                                        var agentB = agentProfileRepository
                                                        .findById(scenario.agentBId())
                                                        .orElseThrow();

                                        agentB.updateAvailability(
                                                        AgentAvailability.OFFLINE);

                                        agentProfileRepository.saveAndFlush(agentB);
                                });

                activeCoordinator = new RoutingConcurrencyCoordinator(
                                Duration.ofSeconds(30));

                try (var coordinator = activeCoordinator) {

                        // Both workers capture the same available candidate
                        // before either worker attempts assignment.

                        doAnswer(invocation -> {

                                @SuppressWarnings("unchecked")
                                List<IntelligentRoutingService.RoutingCandidate> candidates = (List<IntelligentRoutingService.RoutingCandidate>) invocation
                                                .callRealMethod();

                                coordinator.captureRanking(candidates);
                                coordinator.awaitBothRanked();

                                return candidates;

                        }).when(intelligentRoutingService)
                                        .rankCandidates(CATEGORY);

                        var firstFuture = coordinator.submit(
                                        Worker.FIRST,
                                        () -> ticketAssignmentService.autoAssign(
                                                        scenario.ticketAId(),
                                                        null));

                        var secondFuture = coordinator.submit(
                                        Worker.SECOND,
                                        () -> ticketAssignmentService.autoAssign(
                                                        scenario.ticketBId(),
                                                        null));

                        var results = coordinator.awaitResults(
                                        firstFuture,
                                        secondFuture);

                        assertThat(coordinator.getCapturedCandidateIds(
                                        Worker.FIRST))
                                        .containsExactly(scenario.agentAId());

                        assertThat(coordinator.getCapturedCandidateIds(
                                        Worker.SECOND))
                                        .containsExactly(scenario.agentAId());

                        var responses = List.of(
                                        results.first(),
                                        results.second());

                        assertThat(responses.stream()
                                        .filter(TicketAssignmentResponse::assigned)
                                        .count())
                                        .isEqualTo(1L);

                        var assignedResponse = responses.stream()
                                        .filter(TicketAssignmentResponse::assigned)
                                        .findFirst()
                                        .orElseThrow();

                        var unassignedResponse = responses.stream()
                                        .filter(response -> !response.assigned())
                                        .findFirst()
                                        .orElseThrow();

                        assertThat(assignedResponse.changed()).isTrue();

                        assertThat(assignedResponse.assignedAgentId())
                                        .isEqualTo(scenario.agentAId());

                        assertThat(unassignedResponse.changed()).isFalse();

                        verifySingleAutomaticHistory(
                                        assignedResponse.ticketId(),
                                        scenario.agentAId());

                        assertThat(
                                        assignmentHistoryRepository.countByTicket_Id(
                                                        unassignedResponse.ticketId()))
                                        .isZero();
                }

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isEqualTo(1L);

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentBId()))
                                .isZero();

                assertThat(assignmentHistoryRepository.count())
                                .isEqualTo(1L);

                assertThat(activeCoordinator.isExecutorTerminated())
                                .isTrue();
        }

        // @Test
        // void shouldPreventCapacityOverflowDuringConcurrentRouting()
        // throws Exception {

        // FallbackScenario scenario = fixtures.createFallbackScenario();

        // new TransactionTemplate(transactionManager)
        // .executeWithoutResult(status -> {

        // var agentB = agentProfileRepository
        // .findById(scenario.agentBId())
        // .orElseThrow();

        // agentB.updateAvailability(
        // AgentAvailability.OFFLINE);

        // agentProfileRepository.saveAndFlush(agentB);
        // });

        // activeCoordinator = new RoutingConcurrencyCoordinator(
        // Duration.ofSeconds(30));

        // try (var coordinator = activeCoordinator) {

        // // Both workers capture the same available candidate
        // // before either worker attempts assignment.

        // doAnswer(invocation -> {

        // @SuppressWarnings("unchecked")
        // List<IntelligentRoutingService.RoutingCandidate> candidates =
        // (List<IntelligentRoutingService.RoutingCandidate>) invocation
        // .callRealMethod();

        // coordinator.captureRanking(candidates);
        // coordinator.awaitBothRanked();

        // return candidates;

        // }).when(intelligentRoutingService)
        // .rankCandidates(CATEGORY);

        // var firstFuture = coordinator.submit(
        // Worker.FIRST,
        // () -> ticketAssignmentService.autoAssign(
        // scenario.ticketAId(),
        // null));

        // var secondFuture = coordinator.submit(
        // Worker.SECOND,
        // () -> ticketAssignmentService.autoAssign(
        // scenario.ticketBId(),
        // null));

        // var results = coordinator.awaitResults(
        // firstFuture,
        // secondFuture);

        // assertThat(coordinator.getCapturedCandidateIds(
        // Worker.FIRST))
        // .containsExactly(scenario.agentAId());

        // assertThat(coordinator.getCapturedCandidateIds(
        // Worker.SECOND))
        // .containsExactly(scenario.agentAId());

        // var responses = List.of(
        // results.first(),
        // results.second());

        // assertThat(responses.stream()
        // .filter(TicketAssignmentResponse::assigned)
        // .count())
        // .isEqualTo(1L);

        // var assignedResponse = responses.stream()
        // .filter(TicketAssignmentResponse::assigned)
        // .findFirst()
        // .orElseThrow();

        // var unassignedResponse = responses.stream()
        // .filter(response -> !response.assigned())
        // .findFirst()
        // .orElseThrow();

        // assertThat(assignedResponse.changed()).isTrue();

        // assertThat(assignedResponse.assignedAgentId())
        // .isEqualTo(scenario.agentAId());

        // assertThat(unassignedResponse.changed()).isFalse();

        // verifySingleAutomaticHistory(
        // assignedResponse.ticketId(),
        // scenario.agentAId());

        // assertThat(
        // assignmentHistoryRepository.countByTicket_Id(
        // unassignedResponse.ticketId()))
        // .isZero();
        // }

        // assertThat(
        // intelligentRoutingService.countActiveTickets(
        // scenario.agentAId()))
        // .isEqualTo(1L);

        // assertThat(
        // intelligentRoutingService.countActiveTickets(
        // scenario.agentBId()))
        // .isZero();

        // assertThat(assignmentHistoryRepository.count())
        // .isEqualTo(1L);

        // assertThat(activeCoordinator.isExecutorTerminated())
        // .isTrue();
        // }

        @Test
        void shouldCompleteConcurrentFallbackWithoutDeadlock()
                        throws Exception {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                List<Long> ticketIds = new java.util.ArrayList<>();

                ticketIds.add(scenario.ticketAId());
                ticketIds.add(scenario.ticketBId());

                for (int i = 3; i <= 10; i++) {

                        ticketIds.add(
                                        fixtures.createUnassignedTicket(
                                                        scenario.customerId(),
                                                        "AF-10 - Ticket " + i,
                                                        CATEGORY));
                }

                activeCoordinator = new RoutingConcurrencyCoordinator(
                                Duration.ofSeconds(30));

                try (var coordinator = activeCoordinator) {

                        // Synchronize only the initial ranking of each worker.

                        var firstRankingCaptured = new java.util.concurrent.ConcurrentHashMap<Worker, Boolean>();

                        doAnswer(invocation -> {

                                @SuppressWarnings("unchecked")
                                List<IntelligentRoutingService.RoutingCandidate> candidates = (List<IntelligentRoutingService.RoutingCandidate>) invocation
                                                .callRealMethod();

                                Worker worker = coordinator.getCurrentWorker();

                                if (firstRankingCaptured.putIfAbsent(
                                                worker, true) == null) {

                                        coordinator.captureRanking(candidates);
                                        coordinator.awaitBothRanked();
                                }

                                return candidates;

                        }).when(intelligentRoutingService)
                                        .rankCandidates(CATEGORY);

                        var firstFuture = coordinator.submit(
                                        Worker.FIRST,
                                        () -> ticketIds.subList(0, 5)
                                                        .stream()
                                                        .map(id -> ticketAssignmentService
                                                                        .autoAssign(id, null))
                                                        .toList());

                        var secondFuture = coordinator.submit(
                                        Worker.SECOND,
                                        () -> ticketIds.subList(5, 10)
                                                        .stream()
                                                        .map(id -> ticketAssignmentService
                                                                        .autoAssign(id, null))
                                                        .toList());

                        var results = coordinator.awaitResults(
                                        firstFuture,
                                        secondFuture);

                        List<TicketAssignmentResponse> responses = new java.util.ArrayList<>();

                        responses.addAll(results.first());
                        responses.addAll(results.second());

                        assertThat(responses).hasSize(10);

                        assertThat(coordinator.getCapturedCandidateIds(
                                        Worker.FIRST))
                                        .containsExactly(
                                                        scenario.agentAId(),
                                                        scenario.agentBId());

                        assertThat(coordinator.getCapturedCandidateIds(
                                        Worker.SECOND))
                                        .containsExactly(
                                                        scenario.agentAId(),
                                                        scenario.agentBId());

                        assertThat(responses.stream()
                                        .filter(TicketAssignmentResponse::assigned)
                                        .count())
                                        .isEqualTo(3L);

                        assertThat(responses.stream()
                                        .filter(response -> !response.assigned())
                                        .count())
                                        .isEqualTo(7L);

                        for (var response : responses) {

                                if (response.assigned()) {

                                        assertThat(response.changed()).isTrue();

                                        verifySingleAutomaticHistory(
                                                        response.ticketId(),
                                                        response.assignedAgentId());

                                } else {

                                        assertThat(response.changed()).isFalse();

                                        assertThat(
                                                        assignmentHistoryRepository
                                                                        .countByTicket_Id(
                                                                                        response.ticketId()))
                                                        .isZero();
                                }
                        }
                }

                assertThat(activeCoordinator.isExecutorTerminated())
                                .isTrue();

                assertThat(ticketRepository.count())
                                .isEqualTo(10L);

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isEqualTo(1L);

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentBId()))
                                .isEqualTo(2L);

                assertThat(assignmentHistoryRepository.count())
                                .isEqualTo(3L);
        }

        private void changeStateAfterRanking(
                        FallbackScenario scenario,
                        Runnable stateChange) {

                AtomicBoolean mutationExecuted = new AtomicBoolean(false);

                TransactionTemplate mutationTransaction = new TransactionTemplate(transactionManager);

                mutationTransaction.setPropagationBehavior(
                                TransactionDefinition.PROPAGATION_REQUIRES_NEW);

                doAnswer(invocation -> {

                        @SuppressWarnings("unchecked")
                        List<IntelligentRoutingService.RoutingCandidate> candidates = (List<IntelligentRoutingService.RoutingCandidate>) invocation
                                        .callRealMethod();

                        assertThat(candidates)
                                        .extracting(
                                                        IntelligentRoutingService.RoutingCandidate::agentId)
                                        .containsExactly(
                                                        scenario.agentAId(),
                                                        scenario.agentBId());

                        if (!mutationExecuted.compareAndSet(false, true)) {

                                throw new IllegalStateException(
                                                "Unexpected repeated candidate ranking");
                        }

                        mutationTransaction.executeWithoutResult(
                                        status -> stateChange.run());

                        return candidates;

                }).when(intelligentRoutingService)
                                .rankCandidates(CATEGORY);
        }

        // AF-02: FIRST CANDIDATE REACHES CAPACITY

        @Test
        void shouldFallbackWhenFirstCandidateReachesCapacity()
                        throws Exception {

                // 1. CREATE ISOLATED SCENARIO

                FallbackScenario scenario = fixtures.createFallbackScenario();

                verifyInitialState(scenario);

                // 2. VERIFY ORIGINAL RANKING

                var expectedRanking = intelligentRoutingService.rankCandidates(
                                CATEGORY);

                assertThat(expectedRanking)
                                .containsExactly(
                                                new IntelligentRoutingService.RoutingCandidate(
                                                                scenario.agentAId(),
                                                                0L,
                                                                1),

                                                new IntelligentRoutingService.RoutingCandidate(
                                                                scenario.agentBId(),
                                                                0L,
                                                                2));

                clearInvocations(intelligentRoutingService);

                // 3. INITIALIZE TEST COORDINATION

                CandidateAttemptTracker tracker = new CandidateAttemptTracker();

                activeCoordinator = new RoutingConcurrencyCoordinator(
                                Duration.ofSeconds(30));

                try (var coordinator = activeCoordinator) {

                        // 4. INSTALL REAL METHOD INTERCEPTORS

                        new CandidateRankingInterceptor(
                                        intelligentRoutingService,
                                        coordinator)
                                        .interceptWithSynchronization(
                                                        CATEGORY);

                        new CapacityRevalidationInterceptor(
                                        intelligentRoutingService,
                                        coordinator,
                                        tracker)
                                        .interceptCapacityChecks();

                        // 5. EXECUTE CONTROLLED ASSIGNMENTS

                        ControlledAssignmentExecutor executor = new ControlledAssignmentExecutor(
                                        ticketAssignmentService,
                                        coordinator);

                        var firstFuture = executor.submitFirst(
                                        scenario.ticketAId(),
                                        scenario.agentAId());

                        var secondFuture = executor.submitSecond(
                                        scenario.ticketBId());

                        var results = coordinator.awaitResults(
                                        firstFuture,
                                        secondFuture);

                        // 6. VERIFY SYNCHRONIZATION

                        assertThat(coordinator.isBothRanked())
                                        .isTrue();

                        assertThat(coordinator.isFirstAssignmentCompleted())
                                        .isTrue();

                        assertThat(coordinator.getCapturedRankingCount())
                                        .isEqualTo(2);

                        // 7. VERIFY BOTH ORIGINAL RANKINGS

                        assertThat(
                                        coordinator.getCapturedRanking(
                                                        Worker.FIRST))
                                        .isEqualTo(expectedRanking);

                        assertThat(
                                        coordinator.getCapturedRanking(
                                                        Worker.SECOND))
                                        .isEqualTo(expectedRanking);

                        assertThat(
                                        coordinator.getCapturedCandidateIds(
                                                        Worker.FIRST))
                                        .containsExactly(
                                                        scenario.agentAId(),
                                                        scenario.agentBId());

                        assertThat(
                                        coordinator.getCapturedCandidateIds(
                                                        Worker.SECOND))
                                        .containsExactly(
                                                        scenario.agentAId(),
                                                        scenario.agentBId());

                        // 8. VERIFY ACTUAL CAPACITY CHECK SEQUENCE

                        verifyCandidateAttempts(
                                        scenario,
                                        tracker);

                        // 9. VERIFY ASSIGNMENT RESPONSES

                        verifySuccessfulResponse(
                                        results.first(),
                                        scenario.ticketAId(),
                                        scenario.agentAId());

                        verifySuccessfulResponse(
                                        results.second(),
                                        scenario.ticketBId(),
                                        scenario.agentBId());

                        // 10. VERIFY PRODUCTION METHOD INVOCATIONS

                        verify(intelligentRoutingService, times(2))
                                        .rankCandidates(CATEGORY);

                        verify(intelligentRoutingService, times(3))
                                        .hasRemainingCapacity(any());

                }

                // 11. VERIFY EXECUTOR TERMINATION

                assertThat(activeCoordinator.isExecutorTerminated())
                                .isTrue();

                // 12. VERIFY COMMITTED DATABASE STATE

                verifyPersistedAssignments(scenario);

                // 13. VERIFY FINAL WORKLOADS

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isEqualTo(1L);

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentBId()))
                                .isEqualTo(1L);

                // 14. VERIFY ASSIGNMENT HISTORY

                verifyAssignmentHistory(scenario);
        }

        // INITIAL DATABASE PRECONDITIONS

        private void verifyInitialState(
                        FallbackScenario scenario) {

                assertThat(userRepository.count())
                                .isEqualTo(3L);

                assertThat(agentProfileRepository.count())
                                .isEqualTo(2L);

                assertThat(ticketRepository.count())
                                .isEqualTo(2L);

                assertThat(assignmentHistoryRepository.count())
                                .isZero();

                assertThat(scenario.agentAId())
                                .isLessThan(scenario.agentBId());

                assertThat(scenario.ticketAId())
                                .isNotEqualTo(scenario.ticketBId());

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentAId()))
                                .isZero();

                assertThat(
                                intelligentRoutingService.countActiveTickets(
                                                scenario.agentBId()))
                                .isZero();

                TransactionTemplate transactionTemplate = new TransactionTemplate(
                                transactionManager);

                transactionTemplate.executeWithoutResult(status -> {

                        var ticketA = ticketRepository
                                        .findById(scenario.ticketAId())
                                        .orElseThrow();

                        var ticketB = ticketRepository
                                        .findById(scenario.ticketBId())
                                        .orElseThrow();

                        for (var ticket : List.of(ticketA, ticketB)) {

                                assertThat(ticket.getStatus())
                                                .isEqualTo(TicketStatus.OPEN);

                                assertThat(ticket.getCategory())
                                                .isEqualTo(CATEGORY);

                                assertThat(ticket.getCustomer().getId())
                                                .isEqualTo(scenario.customerId());

                                assertThat(ticket.isAssigned())
                                                .isFalse();

                                assertThat(ticket.getAssignedAgent())
                                                .isNull();

                                assertThat(ticket.getAssignmentType())
                                                .isNull();

                                assertThat(ticket.getAssignedAt())
                                                .isNull();
                        }
                });
        }

        // ACTUAL CAPACITY REVALIDATION OBSERVATIONS

        private void verifyCandidateAttempts(
                        FallbackScenario scenario,
                        CandidateAttemptTracker tracker) {

                assertThat(tracker.getAttempts(Worker.FIRST))
                                .containsExactly(
                                                new CandidateAttemptObservation(
                                                                Worker.FIRST,
                                                                1,
                                                                scenario.agentAId(),
                                                                true));

                assertThat(tracker.getAttempts(Worker.SECOND))
                                .containsExactly(
                                                new CandidateAttemptObservation(
                                                                Worker.SECOND,
                                                                1,
                                                                scenario.agentAId(),
                                                                false),

                                                new CandidateAttemptObservation(
                                                                Worker.SECOND,
                                                                2,
                                                                scenario.agentBId(),
                                                                true));

                assertThat(tracker.getAttemptCount(Worker.FIRST))
                                .isEqualTo(1);

                assertThat(tracker.getAttemptCount(Worker.SECOND))
                                .isEqualTo(2);

                assertThat(tracker.getTotalAttemptCount())
                                .isEqualTo(3);
        }

        // ASSIGNMENT RESPONSE VERIFICATION

        private void verifySuccessfulResponse(
                        TicketAssignmentResponse response,
                        Long expectedTicketId,
                        Long expectedAgentId) {

                assertThat(response)
                                .isNotNull();

                assertThat(response.ticketId())
                                .isEqualTo(expectedTicketId);

                assertThat(response.category())
                                .isEqualTo(CATEGORY);

                assertThat(response.status())
                                .isEqualTo(TicketStatus.OPEN);

                assertThat(response.assigned())
                                .isTrue();

                assertThat(response.changed())
                                .isTrue();

                assertThat(response.assignedAgentId())
                                .isEqualTo(expectedAgentId);

                assertThat(response.assignmentType())
                                .isEqualTo(AssignmentType.AUTOMATIC);

                assertThat(response.assignedAt())
                                .isNotNull();
        }

        // COMMITTED ASSIGNMENT VERIFICATION

        private void verifyPersistedAssignments(
                        FallbackScenario scenario) {

                TransactionTemplate transactionTemplate = new TransactionTemplate(
                                transactionManager);

                transactionTemplate.executeWithoutResult(status -> {

                        var ticketA = ticketRepository
                                        .findById(scenario.ticketAId())
                                        .orElseThrow();

                        var ticketB = ticketRepository
                                        .findById(scenario.ticketBId())
                                        .orElseThrow();

                        assertThat(ticketA.isAssigned())
                                        .isTrue();

                        assertThat(ticketB.isAssigned())
                                        .isTrue();

                        assertThat(ticketA.getAssignedAgent().getId())
                                        .isEqualTo(scenario.agentAId());

                        assertThat(ticketB.getAssignedAgent().getId())
                                        .isEqualTo(scenario.agentBId());

                        for (var ticket : List.of(ticketA, ticketB)) {

                                assertThat(ticket.getStatus())
                                                .isEqualTo(TicketStatus.OPEN);

                                assertThat(ticket.getAssignmentType())
                                                .isEqualTo(AssignmentType.AUTOMATIC);

                                assertThat(ticket.getAssignedAt())
                                                .isNotNull();
                        }

                        assertThat(ticketRepository.count())
                                        .isEqualTo(2L);
                });
        }

        // COMMITTED ASSIGNMENT HISTORY VERIFICATION

        private void verifyAssignmentHistory(
                        FallbackScenario scenario) {

                TransactionTemplate transactionTemplate = new TransactionTemplate(
                                transactionManager);

                transactionTemplate.executeWithoutResult(status -> {

                        var historyA = assignmentHistoryRepository
                                        .findByTicket_IdOrderByCreatedAtDescIdDesc(
                                                        scenario.ticketAId());

                        var historyB = assignmentHistoryRepository
                                        .findByTicket_IdOrderByCreatedAtDescIdDesc(
                                                        scenario.ticketBId());

                        assertThat(historyA)
                                        .hasSize(1);

                        assertThat(historyB)
                                        .hasSize(1);

                        var recordA = historyA.getFirst();

                        var recordB = historyB.getFirst();

                        assertThat(recordA.getTicket().getId())
                                        .isEqualTo(scenario.ticketAId());

                        assertThat(recordB.getTicket().getId())
                                        .isEqualTo(scenario.ticketBId());

                        assertThat(recordA.getNewAgent().getId())
                                        .isEqualTo(scenario.agentAId());

                        assertThat(recordB.getNewAgent().getId())
                                        .isEqualTo(scenario.agentBId());

                        for (var record : List.of(recordA, recordB)) {

                                assertThat(record.getPreviousAgent())
                                                .isNull();

                                assertThat(record.getPerformedBy())
                                                .isNull();

                                assertThat(record.getAction())
                                                .isEqualTo(AssignmentAction.ASSIGNED);

                                assertThat(record.getAssignmentType())
                                                .isEqualTo(AssignmentType.AUTOMATIC);

                                assertThat(record.getReason())
                                                .isNotBlank();

                                assertThat(record.getCreatedAt())
                                                .isNotNull();
                        }

                        assertThat(assignmentHistoryRepository.count())
                                        .isEqualTo(2L);
                });
        }
        // private void changeStateAfterRanking(
        // FallbackScenario scenario,
        // Runnable stateChange) {

        // AtomicBoolean mutationExecuted = new AtomicBoolean(false);

        // TransactionTemplate mutationTransaction = new
        // TransactionTemplate(transactionManager);

        // mutationTransaction.setPropagationBehavior(
        // TransactionDefinition.PROPAGATION_REQUIRES_NEW);

        // doAnswer(invocation -> {

        // @SuppressWarnings("unchecked")
        // List<IntelligentRoutingService.RoutingCandidate> candidates =
        // (List<IntelligentRoutingService.RoutingCandidate>) invocation
        // .callRealMethod();

        // assertThat(candidates)
        // .extracting(
        // IntelligentRoutingService.RoutingCandidate::agentId)
        // .containsExactly(
        // scenario.agentAId(),
        // scenario.agentBId());

        // if (!mutationExecuted.compareAndSet(false, true)) {

        // throw new IllegalStateException(
        // "Unexpected repeated candidate ranking");
        // }

        // mutationTransaction.executeWithoutResult(
        // status -> stateChange.run());

        // return candidates;

        // }).when(intelligentRoutingService)
        // .rankCandidates(CATEGORY);
        // }

        private void assignFixtureTicket(
                        Long ticketId,
                        Long agentId) {

                var ticket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var agent = agentProfileRepository
                                .findById(agentId)
                                .orElseThrow();

                ticket.assignAgent(
                                agent,
                                AssignmentType.AUTOMATIC);

                ticketRepository.saveAndFlush(ticket);
        }

        private void verifySingleAutomaticHistory(
                        Long ticketId,
                        Long expectedAgentId) {

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(status -> {

                                        var ticket = ticketRepository
                                                        .findById(ticketId)
                                                        .orElseThrow();

                                        assertThat(ticket.isAssigned()).isTrue();

                                        assertThat(ticket.getAssignedAgent().getId())
                                                        .isEqualTo(expectedAgentId);

                                        assertThat(ticket.getAssignmentType())
                                                        .isEqualTo(AssignmentType.AUTOMATIC);

                                        assertThat(ticket.getAssignedAt())
                                                        .isNotNull();

                                        var history = assignmentHistoryRepository
                                                        .findByTicket_IdOrderByCreatedAtDescIdDesc(
                                                                        ticketId);

                                        assertThat(history).hasSize(1);

                                        var record = history.getFirst();

                                        assertThat(record.getTicket().getId())
                                                        .isEqualTo(ticketId);

                                        assertThat(record.getNewAgent().getId())
                                                        .isEqualTo(expectedAgentId);

                                        assertThat(record.getPreviousAgent())
                                                        .isNull();

                                        assertThat(record.getPerformedBy())
                                                        .isNull();

                                        assertThat(record.getAction())
                                                        .isEqualTo(AssignmentAction.ASSIGNED);

                                        assertThat(record.getAssignmentType())
                                                        .isEqualTo(AssignmentType.AUTOMATIC);

                                        assertThat(record.getReason())
                                                        .isNotBlank();

                                        assertThat(record.getCreatedAt())
                                                        .isNotNull();
                                });
        }

}
