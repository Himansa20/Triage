
package com.example.triage.ticket.application;

import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;

import com.example.triage.support.TicketAssignmentTestFixtures;

import com.example.triage.support.RoutingConcurrencyCoordinator;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import com.example.triage.support.CandidateRankingInterceptor;

import com.example.triage.ticket.domain.TicketCategory;

import com.example.triage.ticket.infrastructure.TicketRepository;

import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;
import com.example.triage.support.ControlledAssignmentExecutor;

import com.example.triage.ticket.domain.AssignmentType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.transaction.PlatformTransactionManager;

import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import org.springframework.jdbc.core.JdbcTemplate;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;
import javax.sql.DataSource;

import java.time.Duration;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.clearInvocations;

class CandidateRankingInterceptionTest
                extends PostgreSQLIntegrationTestSupport {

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

        @MockitoSpyBean
        private IntelligentRoutingService intelligentRoutingService;

        private TicketAssignmentTestFixtures fixtures;
        @Autowired
        private TicketAssignmentService ticketAssignmentService;
        @Autowired
        private TicketStatusHistoryRepository ticketStatusHistoryRepository;
        private RoutingConcurrencyCoordinator activeCoordinator;

        private RoutingConcurrencyCoordinator createCoordinator() {

                if (activeCoordinator != null
                                && !activeCoordinator.isExecutorTerminated()) {

                        throw new IllegalStateException(
                                        "Previous routing executor is still active");
                }

                activeCoordinator = new RoutingConcurrencyCoordinator(
                                Duration.ofSeconds(30));

                return activeCoordinator;
        }

        // VERIFY DATABASE ISOLATION BEFORE CLEANUP

        private void verifyTestDatabase()
                        throws SQLException {

                assertThat(POSTGRES.isRunning())
                                .isTrue();

                try (var connection = dataSource.getConnection()) {

                        assertThat(connection.getMetaData().getURL())
                                        .isEqualTo(POSTGRES.getJdbcUrl());
                }

                String databaseName = new JdbcTemplate(dataSource)
                                .queryForObject(
                                                "SELECT current_database()",
                                                String.class);

                assertThat(databaseName)
                                .isEqualTo("triage_test");
        }

        @BeforeEach
        void setUp() throws SQLException {

                verifyTestDatabase();

                fixtures = new TicketAssignmentTestFixtures(
                                userRepository,
                                agentProfileRepository,
                                ticketRepository,
                                assignmentHistoryRepository,
                                passwordEncoder,
                                transactionManager,
                                dataSource, ticketStatusHistoryRepository);
        }

        @AfterEach
        void tearDown() throws SQLException {

                if (activeCoordinator != null) {

                        activeCoordinator.close();

                        assertThat(
                                        activeCoordinator.isExecutorTerminated())
                                        .as("Routing workers must terminate "
                                                        + "before fixture cleanup")
                                        .isTrue();
                }

                if (fixtures != null) {

                        verifyTestDatabase();

                        fixtures.cleanDatabase();
                }
        }

        @Test
        void shouldInterceptAndPreserveRealRanking()
                        throws Exception {

                var scenario = fixtures.createFallbackScenario();

                // Establish the real baseline before stubbing.

                var expectedRanking = intelligentRoutingService.rankCandidates(
                                TicketCategory.TECHNICAL_SUPPORT);

                assertThat(expectedRanking)
                                .extracting(
                                                IntelligentRoutingService.RoutingCandidate::agentId)
                                .containsExactly(
                                                scenario.agentAId(),
                                                scenario.agentBId());

                clearInvocations(intelligentRoutingService);

                try (var coordinator = createCoordinator()) {

                        var interceptor = new CandidateRankingInterceptor(
                                        intelligentRoutingService,
                                        coordinator);

                        interceptor.interceptCaptureOnly(
                                        TicketCategory.TECHNICAL_SUPPORT);

                        var firstFuture = coordinator.submit(
                                        Worker.FIRST,
                                        () -> intelligentRoutingService
                                                        .rankCandidates(
                                                                        TicketCategory.TECHNICAL_SUPPORT));

                        var secondFuture = coordinator.submit(
                                        Worker.SECOND,
                                        () -> intelligentRoutingService
                                                        .rankCandidates(
                                                                        TicketCategory.TECHNICAL_SUPPORT));

                        var firstRanking = firstFuture.get(
                                        30,
                                        TimeUnit.SECONDS);

                        var secondRanking = secondFuture.get(
                                        30,
                                        TimeUnit.SECONDS);

                        // VERIFY REAL RETURN VALUES

                        assertThat(firstRanking)
                                        .isEqualTo(expectedRanking);

                        assertThat(secondRanking)
                                        .isEqualTo(expectedRanking);

                        // VERIFY CAPTURED SNAPSHOTS

                        assertThat(coordinator.getCapturedRanking(
                                        Worker.FIRST))
                                        .isEqualTo(expectedRanking);

                        assertThat(coordinator.getCapturedRanking(
                                        Worker.SECOND))
                                        .isEqualTo(expectedRanking);

                        assertThat(coordinator.getCapturedRankingCount())
                                        .isEqualTo(2);

                        assertThat(coordinator.isBothRanked())
                                        .isTrue();

                        // VERIFY ORIGINAL CANDIDATE ORDER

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

                        // VERIFY METHOD INVOCATIONS

                        verify(intelligentRoutingService, times(2))
                                        .rankCandidates(
                                                        TicketCategory.TECHNICAL_SUPPORT);

                        // VERIFY NO ASSIGNMENT SIDE EFFECTS

                        assertThat(assignmentHistoryRepository.count())
                                        .isZero();

                        assertThat(ticketRepository.count())
                                        .isEqualTo(2);

                        assertThat(intelligentRoutingService
                                        .countActiveTickets(
                                                        scenario.agentAId()))
                                        .isZero();

                        assertThat(intelligentRoutingService
                                        .countActiveTickets(
                                                        scenario.agentBId()))
                                        .isZero();
                }
        }

        @Test
        void shouldExecuteWorkersInControlledOrder()
                        throws Exception {

                var scenario = fixtures.createFallbackScenario();

                try (var coordinator = createCoordinator()) {

                        // INSTALL REAL RANKING INTERCEPTION

                        var interceptor = new CandidateRankingInterceptor(
                                        intelligentRoutingService,
                                        coordinator);

                        interceptor.interceptWithSynchronization(
                                        TicketCategory.TECHNICAL_SUPPORT);

                        // CREATE CONTROLLED EXECUTOR

                        var executor = new ControlledAssignmentExecutor(
                                        ticketAssignmentService,
                                        coordinator);

                        // SUBMIT BOTH WORKERS BEFORE WAITING

                        var firstFuture = executor.submitFirst(
                                        scenario.ticketAId(),
                                        scenario.agentAId());

                        var secondFuture = executor.submitSecond(
                                        scenario.ticketBId());

                        var results = coordinator.awaitResults(
                                        firstFuture,
                                        secondFuture);

                        var firstResponse = results.first();

                        var secondResponse = results.second();

                        // VERIFY SYNCHRONIZATION STATE

                        assertThat(coordinator.isBothRanked())
                                        .isTrue();

                        assertThat(coordinator
                                        .isFirstAssignmentCompleted())
                                        .isTrue();

                        assertThat(coordinator
                                        .getCapturedRankingCount())
                                        .isEqualTo(2);

                        // VERIFY ORIGINAL RANKINGS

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

                        assertThat(coordinator.getCapturedRanking(
                                        Worker.FIRST))
                                        .isEqualTo(
                                                        coordinator.getCapturedRanking(
                                                                        Worker.SECOND));

                        assertThat(coordinator.getCapturedRanking(
                                        Worker.SECOND).get(0).activeTickets())
                                        .isZero();

                        // VERIFY FIRST ASSIGNMENT RESPONSE

                        assertThat(firstResponse.ticketId())
                                        .isEqualTo(scenario.ticketAId());

                        assertThat(firstResponse.assigned())
                                        .isTrue();

                        assertThat(firstResponse.changed())
                                        .isTrue();

                        assertThat(firstResponse.assignedAgentId())
                                        .isEqualTo(scenario.agentAId());

                        assertThat(firstResponse.assignmentType())
                                        .isEqualTo(AssignmentType.AUTOMATIC);

                        // VERIFY SECOND ASSIGNMENT RESPONSE

                        assertThat(secondResponse.ticketId())
                                        .isEqualTo(scenario.ticketBId());

                        assertThat(secondResponse.assigned())
                                        .isTrue();

                        assertThat(secondResponse.changed())
                                        .isTrue();

                        assertThat(secondResponse.assignedAgentId())
                                        .isEqualTo(scenario.agentBId());

                        assertThat(secondResponse.assignmentType())
                                        .isEqualTo(AssignmentType.AUTOMATIC);

                        // VERIFY RANKING WAS NOT REPEATED

                        verify(intelligentRoutingService, times(2))
                                        .rankCandidates(
                                                        TicketCategory.TECHNICAL_SUPPORT);

                        // VERIFY FINAL WORKLOADS

                        assertThat(intelligentRoutingService
                                        .countActiveTickets(
                                                        scenario.agentAId()))
                                        .isEqualTo(1);

                        assertThat(intelligentRoutingService
                                        .countActiveTickets(
                                                        scenario.agentBId()))
                                        .isEqualTo(1);

                        // VERIFY BASIC HISTORY PERSISTENCE

                        assertThat(assignmentHistoryRepository
                                        .countByTicket_Id(
                                                        scenario.ticketAId()))
                                        .isEqualTo(1);

                        assertThat(assignmentHistoryRepository
                                        .countByTicket_Id(
                                                        scenario.ticketBId()))
                                        .isEqualTo(1);

                        assertThat(assignmentHistoryRepository.count())
                                        .isEqualTo(2);
                }
        }

}
