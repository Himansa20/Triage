
package com.example.triage.ticket.application;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.infrastructure.AgentProfileRepository;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.RoutingConcurrencyCoordinator;
import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;
import com.example.triage.support.RoutingConcurrencyCoordinator.WorkerResults;
import com.example.triage.support.TicketAssignmentTestFixtures;

import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;
import com.example.triage.ticket.api.dto.TicketStatusUpdateResponse;
import com.example.triage.ticket.api.dto.AssignTicketRequest;
import com.example.triage.agent.api.dto.UpdateAgentEnabledRequest;
import com.example.triage.agent.api.dto.UpdateAvailabilityRequest;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;

import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import javax.sql.DataSource;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import com.example.triage.ticket.domain.TicketLifecycleConflictException;
import com.example.triage.ticket.api.dto.TicketAssignmentResponse;
import java.util.function.Supplier;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import static org.assertj.core.api.Assertions.assertThat;
import static com.example.triage.ticket.domain.TicketStatus.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import com.example.triage.ticket.api.dto.UnassignTicketRequest;
import com.example.triage.ticket.domain.AssignmentType;
import org.springframework.security.access.AccessDeniedException;
import com.example.triage.ticket.application.event.TicketStatusChangedEvent;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import com.example.triage.agent.application.AgentService;
import com.example.triage.agent.api.dto.AgentResponse;
import com.example.triage.agent.api.dto.UpdateCapacityRequest;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import java.util.ArrayList;
import java.time.temporal.ChronoUnit;

@Import(TicketLifecycleConcurrencyIntegrationTest.ConcurrencyEventTestConfig.class)
class TicketLifecycleConcurrencyIntegrationTest
                extends PostgreSQLIntegrationTestSupport {

        @Autowired
        private TicketLifecycleService lifecycleService;

        @Autowired
        private TicketAssignmentService ticketAssignmentService;

        @Autowired
        private IntelligentRoutingService intelligentRoutingService;
        @Autowired
        private AgentService agentService;
        @Autowired
        private UserRepository userRepository;

        @Autowired
        private AgentProfileRepository agentProfileRepository;

        @Autowired
        private TicketRepository ticketRepository;

        @Autowired
        private TicketAssignmentHistoryRepository assignmentHistoryRepository;

        @Autowired
        private TicketStatusHistoryRepository statusHistoryRepository;

        @Autowired
        private PasswordEncoder passwordEncoder;

        @Autowired
        private PlatformTransactionManager transactionManager;

        @Autowired
        private DataSource dataSource;
        @Autowired
        private CommittedLifecycleEventRecorder committedEventRecorder;
        private static final Duration WORKER_TIMEOUT = Duration.ofSeconds(30);

        private TicketAssignmentTestFixtures fixtures;

        private User administrator;

        private Long customerId;
        private Long ticketId;

        static class CommittedLifecycleEventRecorder {

                private final List<TicketStatusChangedEvent> events = new ArrayList<>();

                @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = false)
                public synchronized void handleStatusChanged(
                                TicketStatusChangedEvent event) {

                        events.add(event);
                }

                public synchronized List<TicketStatusChangedEvent> getEvents() {

                        return List.copyOf(events);
                }

                public synchronized void clear() {

                        events.clear();
                }
        }

        @TestConfiguration(proxyBeanMethods = false)
        static class ConcurrencyEventTestConfig {

                @Bean
                CommittedLifecycleEventRecorder committedLifecycleEventRecorder() {

                        return new CommittedLifecycleEventRecorder();
                }
        }

        @BeforeEach
        void setUp() {

                PostgreSQLIntegrationTestSupport
                                .verifyIsolatedDatabase(dataSource);

                fixtures = new TicketAssignmentTestFixtures(
                                userRepository,
                                agentProfileRepository,
                                ticketRepository,
                                assignmentHistoryRepository,
                                passwordEncoder,
                                transactionManager,
                                dataSource,
                                statusHistoryRepository);

                fixtures.cleanDatabase();

                Long administratorId = fixtures.createAdministrator(
                                "Concurrency Administrator");

                customerId = fixtures.createCustomer(
                                "Concurrency Customer");

                administrator = userRepository
                                .findById(administratorId)
                                .orElseThrow();

                ticketId = fixtures.createUnassignedTicket(
                                customerId,
                                "Lifecycle concurrency ticket",
                                TicketCategory.TECHNICAL_SUPPORT);
                committedEventRecorder.clear();
        }

        private void assertAgentAccountState(
                        Long agentId,
                        boolean expectedEnabled,
                        AgentAvailability expectedAvailability) {

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(transaction -> {

                                        var agent = agentProfileRepository
                                                        .findById(agentId)
                                                        .orElseThrow();

                                        assertThat(agent.getUser().isEnabled())
                                                        .isEqualTo(expectedEnabled);

                                        assertThat(agent.getAvailability())
                                                        .isEqualTo(expectedAvailability);
                                });
        }

        private record AccountOperationOutcome(
                        boolean succeeded,
                        String rejectionMessage) {
        }

        private WorkerResults<AccountOperationOutcome> executeControlledAccountDisabling(
                        Long agentId,
                        Supplier<AccountOperationOutcome> waitingOperation)
                        throws Exception {

                CountDownLatch accountChangeApplied = new CountDownLatch(1);

                CountDownLatch waitingTransactionStarted = new CountDownLatch(1);

                AtomicInteger disablingBackendPid = new AtomicInteger();

                AtomicInteger waitingBackendPid = new AtomicInteger();

                WorkerResults<AccountOperationOutcome> results = executeConcurrently(

                                // Worker A: Disable account
                                () -> executeAs(
                                                administrator,
                                                () -> executeWithDatabaseTimeout(
                                                                () -> {

                                                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(
                                                                                        dataSource);

                                                                        disablingBackendPid.set(
                                                                                        jdbcTemplate.queryForObject(
                                                                                                        "SELECT pg_backend_pid()",
                                                                                                        Integer.class));

                                                                        agentService.updateEnabledStatus(
                                                                                        agentId,
                                                                                        new UpdateAgentEnabledRequest(
                                                                                                        false));

                                                                        accountChangeApplied.countDown();

                                                                        awaitSignal(
                                                                                        waitingTransactionStarted,
                                                                                        "Waiting operation transaction");

                                                                        awaitDatabaseLockContention(
                                                                                        waitingBackendPid.get(),
                                                                                        disablingBackendPid.get());

                                                                        return new AccountOperationOutcome(
                                                                                        true,
                                                                                        null);
                                                                })),

                                // Worker B: Wait and attempt operation
                                () -> {

                                        awaitSignal(
                                                        accountChangeApplied,
                                                        "Uncommitted account disabling");

                                        try {

                                                return executeWithDatabaseTimeout(
                                                                () -> {

                                                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(
                                                                                        dataSource);

                                                                        waitingBackendPid.set(
                                                                                        jdbcTemplate.queryForObject(
                                                                                                        "SELECT pg_backend_pid()",
                                                                                                        Integer.class));

                                                                        waitingTransactionStarted
                                                                                        .countDown();

                                                                        return waitingOperation.get();
                                                                });

                                        } catch (TicketLifecycleConflictException exception) {

                                                return new AccountOperationOutcome(
                                                                false,
                                                                exception.getMessage());

                                        } catch (ResponseStatusException exception) {

                                                assertThat(exception.getStatusCode())
                                                                .isEqualTo(HttpStatus.CONFLICT);

                                                return new AccountOperationOutcome(
                                                                false,
                                                                exception.getReason());

                                        } catch (AccessDeniedException exception) {

                                                return new AccountOperationOutcome(
                                                                false,
                                                                exception.getMessage());
                                        }
                                });

                assertThat(disablingBackendPid.get())
                                .isPositive();

                assertThat(waitingBackendPid.get())
                                .isPositive()
                                .isNotEqualTo(disablingBackendPid.get());

                assertThat(results.first().succeeded())
                                .isTrue();

                assertThat(results.first().rejectionMessage())
                                .isNull();

                return results;
        }

        @Test
        void shouldRejectReopeningAfterWaitingForAgentDisablingLock()
                        throws Exception {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);
                resolveTicket(ticketId);

                committedEventRecorder.clear();

                assertAgentAccountState(
                                agentId,
                                true,
                                AgentAvailability.AVAILABLE);

                assertAgentWorkload(agentId, 0);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<AccountOperationOutcome> results = executeControlledAccountDisabling(
                                agentId,
                                () -> {

                                        changeStatus(
                                                        ticketId,
                                                        IN_PROGRESS,
                                                        administrator);

                                        return new AccountOperationOutcome(
                                                        true,
                                                        null);
                                });

                assertThat(results.second().succeeded())
                                .isFalse();

                assertThat(results.second().rejectionMessage())
                                .isEqualTo(
                                                "Assigned agent is not eligible for reopening");

                assertAgentAccountState(
                                agentId,
                                false,
                                AgentAvailability.OFFLINE);

                assertReopeningState(
                                ticketId,
                                agentId,
                                false);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(after.getAssignedAt())
                                .isEqualTo(before.getAssignedAt());

                assertThat(after.getAssignmentType())
                                .isEqualTo(before.getAssignmentType());

                assertAgentWorkload(agentId, 0);

                assertThat(getCommittedEvents())
                                .isEmpty();
        }

        @Test
        void shouldRejectManualAssignmentAfterWaitingForAgentDisablingLock()
                        throws Exception {

                Long agentId = createAgent(1);

                assertAgentAccountState(
                                agentId,
                                true,
                                AgentAvailability.AVAILABLE);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(before.isAssigned())
                                .isFalse();

                WorkerResults<AccountOperationOutcome> results = executeControlledAccountDisabling(
                                agentId,
                                () -> {

                                        ticketAssignmentService.assignManually(
                                                        ticketId,
                                                        new AssignTicketRequest(
                                                                        agentId,
                                                                        "Concurrent disabled agent assignment"),
                                                        administrator);

                                        return new AccountOperationOutcome(
                                                        true,
                                                        null);
                                });

                assertThat(results.second().succeeded())
                                .isFalse();

                assertThat(results.second().rejectionMessage())
                                .isEqualTo(
                                                "Agent account is disabled or ineligible");

                assertAgentAccountState(
                                agentId,
                                false,
                                AgentAvailability.OFFLINE);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(OPEN);

                assertThat(after.isAssigned())
                                .isFalse();

                assertThat(after.getAssignedAgent())
                                .isNull();

                assertThat(after.getAssignedAt())
                                .isNull();

                assertThat(after.getAssignmentType())
                                .isNull();

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertAgentWorkload(agentId, 0);

                assertThat(getCommittedEvents())
                                .isEmpty();
        }

        @Test
        void shouldRejectAvailabilityUpdateAfterWaitingForAgentDisablingLock()
                        throws Exception {

                Long agentId = createAgent(1);

                User agentUser = getAgentUser(agentId);

                assertAgentAccountState(
                                agentId,
                                true,
                                AgentAvailability.AVAILABLE);

                WorkerResults<AccountOperationOutcome> results = executeControlledAccountDisabling(
                                agentId,
                                () -> executeAs(
                                                agentUser,
                                                () -> {

                                                        agentService.updateMyAvailability(
                                                                        new UpdateAvailabilityRequest(
                                                                                        AgentAvailability.AVAILABLE));

                                                        return new AccountOperationOutcome(
                                                                        true,
                                                                        null);
                                                }));

                assertThat(results.second().succeeded())
                                .isFalse();

                assertThat(results.second().rejectionMessage())
                                .isEqualTo(
                                                "Agent account is not authorized");

                assertAgentAccountState(
                                agentId,
                                false,
                                AgentAvailability.OFFLINE);

                assertAgentCapacity(agentId, 1);

                assertAgentWorkload(agentId, 0);

                assertThat(getCommittedEvents())
                                .isEmpty();
        }

        private <T> T executeAs(
                        User actor,
                        Supplier<T> operation) {

                var previousContext = SecurityContextHolder.getContext();

                var context = SecurityContextHolder.createEmptyContext();

                var authentication = new UsernamePasswordAuthenticationToken(
                                actor.getEmail(),
                                null,
                                List.of(
                                                new SimpleGrantedAuthority(
                                                                "ROLE_" + actor.getRole().name())));

                context.setAuthentication(authentication);

                SecurityContextHolder.setContext(context);

                try {

                        return operation.get();

                } finally {

                        SecurityContextHolder.clearContext();

                        SecurityContextHolder.setContext(previousContext);
                }
        }

        private AgentResponse updateAgentCapacity(
                        Long agentId,
                        int requestedCapacity) {

                return executeAs(
                                administrator,
                                () -> executeWithDatabaseTimeout(
                                                () -> agentService.updateCapacity(
                                                                agentId,
                                                                new UpdateCapacityRequest(
                                                                                requestedCapacity))));
        }

        private void assertAgentCapacity(
                        Long agentId,
                        int expectedCapacity) {

                var agent = agentProfileRepository
                                .findById(agentId)
                                .orElseThrow();

                assertThat(agent.getMaxActiveTickets())
                                .isEqualTo(expectedCapacity);
        }

        private CapacityOperationOutcome attemptCapacityReduction(
                        Long agentId,
                        int requestedCapacity) {

                try {

                        updateAgentCapacity(
                                        agentId,
                                        requestedCapacity);

                        return new CapacityOperationOutcome(
                                        "CAPACITY_REDUCTION",
                                        true,
                                        null);

                } catch (ResponseStatusException exception) {

                        assertThat(exception.getStatusCode())
                                        .isEqualTo(HttpStatus.CONFLICT);

                        assertThat(exception.getReason())
                                        .isEqualTo(
                                                        "Maximum capacity cannot be lower "
                                                                        + "than current active ticket workload");

                        return new CapacityOperationOutcome(
                                        "CAPACITY_REDUCTION",
                                        false,
                                        exception.getReason());
                }
        }

        @Test
        void shouldAllowIncreasingAgentCapacity() {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);

                assertAgentCapacity(agentId, 1);
                assertAgentWorkload(agentId, 1);

                updateAgentCapacity(agentId, 3);

                assertAgentCapacity(agentId, 3);
                assertAgentWorkload(agentId, 1);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getAssignedAgent()
                                .getId())
                                .isEqualTo(agentId);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertThat(getCommittedEvents())
                                .isEmpty();
        }

        @Test
        void shouldAllowCapacityReductionEqualToActiveWorkload() {

                Long agentId = createAgent(5);

                Long secondTicketId = createAdditionalTicket(
                                "Capacity reduction boundary ticket");

                assignTicket(ticketId, agentId);
                assignTicket(secondTicketId, agentId);

                assertAgentWorkload(agentId, 2);

                updateAgentCapacity(agentId, 2);

                assertAgentCapacity(agentId, 2);
                assertAgentWorkload(agentId, 2);

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(transaction -> {

                                        var agent = agentProfileRepository
                                                        .findById(agentId)
                                                        .orElseThrow();

                                        assertThat(intelligentRoutingService
                                                        .hasRemainingCapacity(agent))
                                                        .isFalse();
                                });

                assertThat(getCommittedEvents())
                                .isEmpty();
        }

        @Test
        void shouldRejectCapacityReductionBelowActiveWorkload() {

                Long agentId = createAgent(3);

                Long secondTicketId = createAdditionalTicket(
                                "Pending capacity validation ticket");

                assignTicket(ticketId, agentId);
                assignTicket(secondTicketId, agentId);

                changeStatus(
                                secondTicketId,
                                IN_PROGRESS,
                                administrator);

                changeStatus(
                                secondTicketId,
                                PENDING,
                                administrator);

                committedEventRecorder.clear();

                assertAgentWorkload(agentId, 2);

                var before = agentProfileRepository
                                .findById(agentId)
                                .orElseThrow();

                assertThatThrownBy(
                                () -> updateAgentCapacity(agentId, 1))
                                .isInstanceOfSatisfying(
                                                ResponseStatusException.class,
                                                exception -> {

                                                        assertThat(exception.getStatusCode())
                                                                        .isEqualTo(HttpStatus.CONFLICT);

                                                        assertThat(exception.getReason())
                                                                        .isEqualTo(
                                                                                        "Maximum capacity cannot be lower "
                                                                                                        + "than current active ticket workload");
                                                });

                var after = agentProfileRepository
                                .findById(agentId)
                                .orElseThrow();

                assertThat(after.getMaxActiveTickets())
                                .isEqualTo(3);

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertAgentWorkload(agentId, 2);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(OPEN);

                assertThat(ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(PENDING);

                assertThat(getCommittedEvents())
                                .isEmpty();
        }

        @Test
        void shouldPreserveCapacityDuringConcurrentReductionAndReopening()
                        throws Exception {

                Long agentId = createAgent(2);

                assignTicket(ticketId, agentId);
                resolveTicket(ticketId);

                Long activeTicketId = createAdditionalTicket(
                                "Existing active workload ticket");

                assignTicket(activeTicketId, agentId);

                committedEventRecorder.clear();

                assertAgentCapacity(agentId, 2);
                assertAgentWorkload(agentId, 1);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<CapacityOperationOutcome> results = executeConcurrently(

                                () -> attemptReopening(ticketId),

                                () -> attemptCapacityReduction(
                                                agentId,
                                                1));

                assertThat(List.of(
                                results.first().changed(),
                                results.second().changed()))
                                .containsExactlyInAnyOrder(
                                                true,
                                                false);

                boolean reopened = results.first().changed();

                assertAgentCapacity(
                                agentId,
                                reopened ? 2 : 1);

                assertAgentWorkload(
                                agentId,
                                reopened ? 2 : 1);

                assertReopeningState(
                                ticketId,
                                agentId,
                                reopened);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getVersion())
                                .isEqualTo(
                                                before.getVersion()
                                                                + (reopened ? 1 : 0));

                if (reopened) {

                        assertThat(results.second().rejectionMessage())
                                        .isEqualTo(
                                                        "Maximum capacity cannot be lower "
                                                                        + "than current active ticket workload");

                        assertThat(getCommittedEvents())
                                        .hasSize(1);

                        assertCommittedEventMatchesHistory(
                                        getCommittedEvents().getFirst());

                } else {

                        assertThat(results.first().rejectionMessage())
                                        .isEqualTo(
                                                        "Assigned agent has reached "
                                                                        + "maximum active ticket capacity");

                        assertThat(after.getUpdatedAt())
                                        .isEqualTo(before.getUpdatedAt());

                        assertThat(getCommittedEvents())
                                        .isEmpty();
                }
        }

        @Test
        void shouldPreserveCapacityDuringConcurrentReductionAndManualAssignment()
                        throws Exception {

                Long agentId = createAgent(2);

                assignTicket(ticketId, agentId);

                Long secondTicketId = createAdditionalTicket(
                                "Concurrent capacity assignment ticket");

                assertAgentCapacity(agentId, 2);
                assertAgentWorkload(agentId, 1);

                var before = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                WorkerResults<CapacityOperationOutcome> results = executeConcurrently(

                                () -> attemptManualAssignment(
                                                secondTicketId,
                                                agentId),

                                () -> attemptCapacityReduction(
                                                agentId,
                                                1));

                assertThat(List.of(
                                results.first().changed(),
                                results.second().changed()))
                                .containsExactlyInAnyOrder(
                                                true,
                                                false);

                boolean assigned = results.first().changed();

                assertAgentCapacity(
                                agentId,
                                assigned ? 2 : 1);

                assertAgentWorkload(
                                agentId,
                                assigned ? 2 : 1);

                var after = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(OPEN);

                assertThat(after.isAssigned())
                                .isEqualTo(assigned);

                assertThat(after.getVersion())
                                .isEqualTo(
                                                before.getVersion()
                                                                + (assigned ? 1 : 0));

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(secondTicketId))
                                .isEqualTo(assigned ? 1L : 0L);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(secondTicketId))
                                .isZero();

                if (assigned) {

                        assertThat(after.getAssignedAgent().getId())
                                        .isEqualTo(agentId);

                        assertThat(results.second().rejectionMessage())
                                        .isEqualTo(
                                                        "Maximum capacity cannot be lower "
                                                                        + "than current active ticket workload");

                } else {

                        assertThat(after.getAssignedAgent())
                                        .isNull();

                        assertThat(after.getUpdatedAt())
                                        .isEqualTo(before.getUpdatedAt());

                        assertThat(results.first().rejectionMessage())
                                        .isEqualTo(
                                                        "Agent has reached maximum "
                                                                        + "active ticket capacity");
                }

                assertThat(getCommittedEvents())
                                .isEmpty();
        }

        private CapacityOperationOutcome attemptManualAssignment(
                        Long targetTicketId,
                        Long agentId) {

                try {

                        TicketAssignmentResponse response = executeWithDatabaseTimeout(
                                        () -> ticketAssignmentService
                                                        .assignManually(
                                                                        targetTicketId,
                                                                        new AssignTicketRequest(
                                                                                        agentId,
                                                                                        "Concurrent manual assignment"),
                                                                        administrator));

                        assertThat(response.ticketId())
                                        .isEqualTo(targetTicketId);

                        assertThat(response.assigned())
                                        .isTrue();

                        assertThat(response.changed())
                                        .isTrue();

                        assertThat(response.assignedAgentId())
                                        .isEqualTo(agentId);

                        return new CapacityOperationOutcome(
                                        "MANUAL_ASSIGN",
                                        true,
                                        null);

                } catch (ResponseStatusException exception) {

                        assertThat(exception.getStatusCode())
                                        .isEqualTo(HttpStatus.CONFLICT);

                        assertThat(exception.getReason())
                                        .isEqualTo(
                                                        "Agent has reached maximum "
                                                                        + "active ticket capacity");

                        return new CapacityOperationOutcome(
                                        "MANUAL_ASSIGN",
                                        false,
                                        exception.getReason());
                }
        }

        private User getAgentUser(Long agentId) {

                return new TransactionTemplate(transactionManager)
                                .execute(transaction -> {

                                        var profile = agentProfileRepository
                                                        .findById(agentId)
                                                        .orElseThrow();

                                        return userRepository
                                                        .findById(profile.getUser().getId())
                                                        .orElseThrow();
                                });
        }

        private record OwnershipOutcome(
                        boolean changed,
                        String denialMessage) {

                boolean denied() {
                        return denialMessage != null;
                }
        }

        private OwnershipOutcome attemptOwnedStatusUpdate(
                        Long targetTicketId,
                        User actor) {

                try {

                        TicketStatusUpdateResponse response = changeStatusWithTimeout(
                                        targetTicketId,
                                        IN_PROGRESS,
                                        actor);

                        assertThat(response.changed())
                                        .isTrue();

                        assertThat(response.status())
                                        .isEqualTo(IN_PROGRESS);

                        return new OwnershipOutcome(
                                        true,
                                        null);

                } catch (AccessDeniedException exception) {

                        assertThat(exception.getMessage())
                                        .isEqualTo(
                                                        "Ticket is not assigned to this agent");

                        return new OwnershipOutcome(
                                        false,
                                        exception.getMessage());
                }
        }

        private TicketAssignmentResponse reassignTicket(
                        Long targetTicketId,
                        Long newAgentId) {

                return executeWithDatabaseTimeout(
                                () -> ticketAssignmentService.assignManually(
                                                targetTicketId,
                                                new AssignTicketRequest(
                                                                newAgentId,
                                                                "Concurrent ticket reassignment"),
                                                administrator));
        }

        private TicketAssignmentResponse unassignTicket(
                        Long targetTicketId) {

                return executeWithDatabaseTimeout(
                                () -> ticketAssignmentService.unassign(
                                                targetTicketId,
                                                new UnassignTicketRequest(
                                                                "Concurrent ticket unassignment"),
                                                administrator));
        }

        private void assertOwnershipStatusHistory(
                        Long targetTicketId,
                        User expectedActor,
                        boolean changed) {

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(transaction -> {

                                        assertThat(statusHistoryRepository
                                                        .countByTicket_Id(targetTicketId))
                                                        .isEqualTo(changed ? 1L : 0L);

                                        if (!changed) {
                                                return;
                                        }

                                        var history = statusHistoryRepository
                                                        .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                                                                        targetTicketId)
                                                        .orElseThrow();

                                        assertThat(history.getPreviousStatus())
                                                        .isEqualTo(OPEN);

                                        assertThat(history.getNewStatus())
                                                        .isEqualTo(IN_PROGRESS);

                                        assertThat(history.getPerformedBy().getId())
                                                        .isEqualTo(expectedActor.getId());
                                });
        }

        @Test
        void shouldRespectPreviousAgentOwnershipDuringConcurrentReassignment()
                        throws Exception {

                Long previousAgentId = createAgent(1);
                Long newAgentId = createAgent(1);

                User previousAgent = getAgentUser(previousAgentId);

                assignTicket(ticketId, previousAgentId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<OwnershipOutcome> results = executeConcurrently(

                                () -> {

                                        TicketAssignmentResponse response = reassignTicket(
                                                        ticketId,
                                                        newAgentId);

                                        assertThat(response.changed())
                                                        .isTrue();

                                        assertThat(response.assignedAgentId())
                                                        .isEqualTo(newAgentId);

                                        return new OwnershipOutcome(
                                                        true,
                                                        null);
                                },

                                () -> attemptOwnedStatusUpdate(
                                                ticketId,
                                                previousAgent));

                assertThat(results.first().changed())
                                .isTrue();

                boolean statusChanged = results.second().changed();

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getAssignedAgent().getId())
                                .isEqualTo(newAgentId);

                assertThat(after.getStatus())
                                .isEqualTo(
                                                statusChanged ? IN_PROGRESS : OPEN);

                assertThat(after.getVersion())
                                .isEqualTo(
                                                before.getVersion()
                                                                + 1
                                                                + (statusChanged ? 1 : 0));

                assertThat(results.second().denied())
                                .isEqualTo(!statusChanged);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertOwnershipStatusHistory(
                                ticketId,
                                previousAgent,
                                statusChanged);

                assertAgentWorkload(previousAgentId, 0);
                assertAgentWorkload(newAgentId, 1);
        }

        @Test
        void shouldRespectAgentOwnershipDuringConcurrentUnassignment()
                        throws Exception {

                Long agentId = createAgent(1);

                User agent = getAgentUser(agentId);

                assignTicket(ticketId, agentId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<OwnershipOutcome> results = executeConcurrently(

                                () -> {

                                        TicketAssignmentResponse response = unassignTicket(ticketId);

                                        assertThat(response.changed())
                                                        .isTrue();

                                        assertThat(response.assigned())
                                                        .isFalse();

                                        return new OwnershipOutcome(
                                                        true,
                                                        null);
                                },

                                () -> attemptOwnedStatusUpdate(
                                                ticketId,
                                                agent));

                assertThat(results.first().changed())
                                .isTrue();

                boolean statusChanged = results.second().changed();

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.isAssigned())
                                .isFalse();

                assertThat(after.getAssignedAgent())
                                .isNull();

                assertThat(after.getAssignedAt())
                                .isNull();

                assertThat(after.getAssignmentType())
                                .isNull();

                assertThat(after.getStatus())
                                .isEqualTo(
                                                statusChanged ? IN_PROGRESS : OPEN);

                assertThat(after.getVersion())
                                .isEqualTo(
                                                before.getVersion()
                                                                + 1
                                                                + (statusChanged ? 1 : 0));

                assertThat(results.second().denied())
                                .isEqualTo(!statusChanged);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertOwnershipStatusHistory(
                                ticketId,
                                agent,
                                statusChanged);

                assertAgentWorkload(agentId, 0);
        }

        @Test
        void shouldRespectNewAgentOwnershipDuringConcurrentReassignment()
                        throws Exception {

                Long previousAgentId = createAgent(1);
                Long newAgentId = createAgent(1);

                User newAgent = getAgentUser(newAgentId);

                assignTicket(ticketId, previousAgentId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<OwnershipOutcome> results = executeConcurrently(

                                () -> {

                                        TicketAssignmentResponse response = reassignTicket(
                                                        ticketId,
                                                        newAgentId);

                                        assertThat(response.changed())
                                                        .isTrue();

                                        assertThat(response.assignedAgentId())
                                                        .isEqualTo(newAgentId);

                                        return new OwnershipOutcome(
                                                        true,
                                                        null);
                                },

                                () -> attemptOwnedStatusUpdate(
                                                ticketId,
                                                newAgent));

                boolean statusChanged = results.second().changed();

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getAssignedAgent().getId())
                                .isEqualTo(newAgentId);

                assertThat(after.getStatus())
                                .isEqualTo(
                                                statusChanged ? IN_PROGRESS : OPEN);

                assertThat(after.getVersion())
                                .isEqualTo(
                                                before.getVersion()
                                                                + 1
                                                                + (statusChanged ? 1 : 0));

                assertThat(results.second().denied())
                                .isEqualTo(!statusChanged);

                assertOwnershipStatusHistory(
                                ticketId,
                                newAgent,
                                statusChanged);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertAgentWorkload(previousAgentId, 0);
                assertAgentWorkload(newAgentId, 1);

                // New owner must now have access regardless
                // of the original concurrent execution order.

                TicketStatusUpdateResponse retry = changeStatusWithTimeout(
                                ticketId,
                                IN_PROGRESS,
                                newAgent);

                assertThat(retry.changed())
                                .isEqualTo(!statusChanged);

                assertThat(retry.status())
                                .isEqualTo(IN_PROGRESS);

                assertOwnershipStatusHistory(
                                ticketId,
                                newAgent,
                                true);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getVersion())
                                .isEqualTo(before.getVersion() + 2);
        }

        @Test
        void shouldPreserveBothAdministratorOperationsDuringConcurrentReassignment()
                        throws Exception {

                Long previousAgentId = createAgent(1);
                Long newAgentId = createAgent(1);

                assignTicket(ticketId, previousAgentId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<OwnershipOutcome> results = executeConcurrently(

                                () -> {

                                        TicketAssignmentResponse response = reassignTicket(
                                                        ticketId,
                                                        newAgentId);

                                        assertThat(response.changed())
                                                        .isTrue();

                                        return new OwnershipOutcome(
                                                        true,
                                                        null);
                                },

                                () -> attemptOwnedStatusUpdate(
                                                ticketId,
                                                administrator));

                assertThat(List.of(
                                results.first(),
                                results.second()))
                                .allSatisfy(outcome -> {

                                        assertThat(outcome.changed())
                                                        .isTrue();

                                        assertThat(outcome.denied())
                                                        .isFalse();
                                });

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(after.getAssignedAgent().getId())
                                .isEqualTo(newAgentId);

                assertThat(after.getAssignmentType())
                                .isEqualTo(AssignmentType.MANUAL);

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion() + 2);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertOwnershipStatusHistory(
                                ticketId,
                                administrator,
                                true);

                assertAgentWorkload(previousAgentId, 0);
                assertAgentWorkload(newAgentId, 1);
        }

        private WorkerResults<OwnershipOutcome> executeControlledOwnershipChange(
                        Supplier<TicketAssignmentResponse> assignmentOperation,
                        User previousAgent) throws Exception {

                CountDownLatch assignmentApplied = new CountDownLatch(1);

                CountDownLatch statusTransactionStarted = new CountDownLatch(1);

                AtomicInteger assignmentBackendPid = new AtomicInteger();

                AtomicInteger statusBackendPid = new AtomicInteger();

                WorkerResults<OwnershipOutcome> results = executeConcurrently(

                                // FIRST WORKER
                                () -> executeWithDatabaseTimeout(() -> {

                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                                        assignmentBackendPid.set(
                                                        jdbcTemplate.queryForObject(
                                                                        "SELECT pg_backend_pid()",
                                                                        Integer.class));

                                        TicketAssignmentResponse response = assignmentOperation.get();

                                        assertThat(response.changed())
                                                        .isTrue();

                                        assignmentApplied.countDown();

                                        awaitSignal(
                                                        statusTransactionStarted,
                                                        "Status update transaction");

                                        awaitDatabaseLockContention(
                                                        statusBackendPid.get(),
                                                        assignmentBackendPid.get());

                                        // Commit occurs after callback returns.

                                        return new OwnershipOutcome(
                                                        true,
                                                        null);
                                }),

                                // SECOND WORKER
                                () -> {

                                        awaitSignal(
                                                        assignmentApplied,
                                                        "Uncommitted assignment change");

                                        try {

                                                return executeWithDatabaseTimeout(
                                                                () -> {

                                                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(
                                                                                        dataSource);

                                                                        statusBackendPid.set(
                                                                                        jdbcTemplate.queryForObject(
                                                                                                        "SELECT pg_backend_pid()",
                                                                                                        Integer.class));

                                                                        statusTransactionStarted
                                                                                        .countDown();

                                                                        TicketStatusUpdateResponse response = changeStatus(
                                                                                        ticketId,
                                                                                        IN_PROGRESS,
                                                                                        previousAgent);

                                                                        return new OwnershipOutcome(
                                                                                        response.changed(),
                                                                                        null);
                                                                });

                                        } catch (AccessDeniedException exception) {

                                                assertThat(exception.getMessage())
                                                                .isEqualTo(
                                                                                "Ticket is not assigned "
                                                                                                + "to this agent");

                                                return new OwnershipOutcome(
                                                                false,
                                                                exception.getMessage());
                                        }
                                });

                assertThat(assignmentBackendPid.get())
                                .isPositive();

                assertThat(statusBackendPid.get())
                                .isPositive()
                                .isNotEqualTo(assignmentBackendPid.get());

                return results;
        }

        @Test
        void shouldRejectPreviousAgentAfterWaitingForReassignmentLock()
                        throws Exception {

                Long previousAgentId = createAgent(1);
                Long newAgentId = createAgent(1);

                User previousAgent = getAgentUser(previousAgentId);

                assignTicket(ticketId, previousAgentId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<OwnershipOutcome> results = executeControlledOwnershipChange(

                                () -> ticketAssignmentService
                                                .assignManually(
                                                                ticketId,
                                                                new AssignTicketRequest(
                                                                                newAgentId,
                                                                                "Controlled reassignment"),
                                                                administrator),

                                previousAgent);

                assertThat(results.first().changed())
                                .isTrue();

                assertThat(results.second().changed())
                                .isFalse();

                assertThat(results.second().denied())
                                .isTrue();

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(OPEN);

                assertThat(after.getAssignedAgent().getId())
                                .isEqualTo(newAgentId);

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion() + 1);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertAgentWorkload(previousAgentId, 0);
                assertAgentWorkload(newAgentId, 1);
        }

        @Test
        void shouldRejectPreviousAgentAfterWaitingForUnassignmentLock()
                        throws Exception {

                Long agentId = createAgent(1);

                User agent = getAgentUser(agentId);

                assignTicket(ticketId, agentId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<OwnershipOutcome> results = executeControlledOwnershipChange(

                                () -> ticketAssignmentService
                                                .unassign(
                                                                ticketId,
                                                                new UnassignTicketRequest(
                                                                                "Controlled unassignment"),
                                                                administrator),

                                agent);

                assertThat(results.first().changed())
                                .isTrue();

                assertThat(results.second().changed())
                                .isFalse();

                assertThat(results.second().denied())
                                .isTrue();

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(OPEN);

                assertThat(after.isAssigned())
                                .isFalse();

                assertThat(after.getAssignedAgent())
                                .isNull();

                assertThat(after.getAssignedAt())
                                .isNull();

                assertThat(after.getAssignmentType())
                                .isNull();

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion() + 1);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertAgentWorkload(agentId, 0);
        }

        @Test
        void shouldPreventCapacityOverflowBetweenReopeningAndManualAssignment()
                        throws Exception {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);

                resolveTicket(ticketId);

                Long unassignedTicketId = createAdditionalTicket(
                                "Concurrent manual assignment ticket");

                assertAgentWorkload(agentId, 0);

                var reopeningBefore = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var assignmentBefore = ticketRepository
                                .findById(unassignedTicketId)
                                .orElseThrow();

                WorkerResults<CapacityOperationOutcome> results = executeConcurrently(
                                () -> attemptReopening(ticketId),
                                () -> attemptManualAssignment(
                                                unassignedTicketId,
                                                agentId));

                assertThat(List.of(
                                results.first(),
                                results.second()))
                                .extracting(CapacityOperationOutcome::changed)
                                .containsExactlyInAnyOrder(true, false);

                boolean reopened = results.first().changed();

                boolean assigned = results.second().changed();

                assertAgentWorkload(agentId, 1);

                assertReopeningState(
                                ticketId,
                                agentId,
                                reopened);

                var reopeningAfter = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var assignmentAfter = ticketRepository
                                .findById(unassignedTicketId)
                                .orElseThrow();

                assertThat(reopeningAfter.getVersion())
                                .isEqualTo(
                                                reopeningBefore.getVersion()
                                                                + (reopened ? 1 : 0));

                assertThat(assignmentAfter.getVersion())
                                .isEqualTo(
                                                assignmentBefore.getVersion()
                                                                + (assigned ? 1 : 0));

                assertThat(assignmentAfter.getStatus())
                                .isEqualTo(OPEN);

                assertThat(assignmentAfter.isAssigned())
                                .isEqualTo(assigned);

                if (assigned) {

                        assertThat(assignmentAfter
                                        .getAssignedAgent()
                                        .getId())
                                        .isEqualTo(agentId);

                } else {

                        assertThat(assignmentAfter.getUpdatedAt())
                                        .isEqualTo(
                                                        assignmentBefore.getUpdatedAt());

                        assertThat(results.second().rejectionMessage())
                                        .isEqualTo(
                                                        "Agent has reached maximum "
                                                                        + "active ticket capacity");
                }

                if (!reopened) {

                        assertThat(reopeningAfter.getUpdatedAt())
                                        .isEqualTo(
                                                        reopeningBefore.getUpdatedAt());

                        assertThat(results.first().rejectionMessage())
                                        .isEqualTo(
                                                        "Assigned agent has reached "
                                                                        + "maximum active ticket capacity");
                }

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(unassignedTicketId))
                                .isEqualTo(assigned ? 1L : 0L);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(unassignedTicketId))
                                .isZero();
        }

        private CapacityOperationOutcome attemptResolution(
                        Long targetTicketId) {

                TicketStatusUpdateResponse response = changeStatusWithTimeout(
                                targetTicketId,
                                RESOLVED,
                                administrator);

                assertThat(response.changed())
                                .isTrue();

                assertThat(response.previousStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(response.status())
                                .isEqualTo(RESOLVED);

                return new CapacityOperationOutcome(
                                "RESOLVE",
                                true,
                                null);
        }

        @Test
        void shouldMaintainConsistentCapacityDuringResolutionAndManualAssignment()
                        throws Exception {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);

                changeStatus(
                                ticketId,
                                IN_PROGRESS,
                                administrator);

                Long unassignedTicketId = createAdditionalTicket(
                                "Assignment during resolution");

                assertAgentWorkload(agentId, 1);

                var resolutionBefore = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var assignmentBefore = ticketRepository
                                .findById(unassignedTicketId)
                                .orElseThrow();

                WorkerResults<CapacityOperationOutcome> results = executeConcurrently(
                                () -> attemptResolution(ticketId),
                                () -> attemptManualAssignment(
                                                unassignedTicketId,
                                                agentId));

                assertThat(results.first().changed())
                                .isTrue();

                assertThat(results.first().rejectionMessage())
                                .isNull();

                boolean assigned = results.second().changed();

                var resolvedTicket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var assignmentTicket = ticketRepository
                                .findById(unassignedTicketId)
                                .orElseThrow();

                // Resolution must always succeed.

                assertThat(resolvedTicket.getStatus())
                                .isEqualTo(RESOLVED);

                assertThat(resolvedTicket.getVersion())
                                .isEqualTo(
                                                resolutionBefore.getVersion() + 1);

                assertThat(resolvedTicket.isAssigned())
                                .isTrue();

                assertThat(resolvedTicket
                                .getAssignedAgent()
                                .getId())
                                .isEqualTo(agentId);

                assertThat(resolvedTicket.getAssignedAt())
                                .isEqualTo(
                                                resolutionBefore.getAssignedAt());

                assertThat(resolvedTicket.getAssignmentType())
                                .isEqualTo(
                                                resolutionBefore.getAssignmentType());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                // Assignment may succeed or receive a capacity conflict.

                assertThat(assignmentTicket.getStatus())
                                .isEqualTo(OPEN);

                assertThat(assignmentTicket.isAssigned())
                                .isEqualTo(assigned);

                assertThat(assignmentTicket.getVersion())
                                .isEqualTo(
                                                assignmentBefore.getVersion()
                                                                + (assigned ? 1 : 0));

                assertThat(statusHistoryRepository
                                .countByTicket_Id(unassignedTicketId))
                                .isZero();

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(unassignedTicketId))
                                .isEqualTo(assigned ? 1L : 0L);

                if (assigned) {

                        assertThat(assignmentTicket
                                        .getAssignedAgent()
                                        .getId())
                                        .isEqualTo(agentId);

                        assertThat(results.second().rejectionMessage())
                                        .isNull();

                        assertAgentWorkload(agentId, 1);

                } else {

                        assertThat(results.second().rejectionMessage())
                                        .isEqualTo(
                                                        "Agent has reached maximum "
                                                                        + "active ticket capacity");

                        assertThat(assignmentTicket.getUpdatedAt())
                                        .isEqualTo(
                                                        assignmentBefore.getUpdatedAt());

                        assertAgentWorkload(agentId, 0);

                        // Capacity is now available after resolution.
                        // A subsequent assignment must succeed.

                        CapacityOperationOutcome retry = attemptManualAssignment(
                                        unassignedTicketId,
                                        agentId);

                        assertThat(retry.changed())
                                        .isTrue();

                        assertThat(retry.rejectionMessage())
                                        .isNull();

                        assertAgentWorkload(agentId, 1);

                        var assignedAfterRetry = ticketRepository
                                        .findById(unassignedTicketId)
                                        .orElseThrow();

                        assertThat(assignedAfterRetry.isAssigned())
                                        .isTrue();

                        assertThat(assignedAfterRetry
                                        .getAssignedAgent()
                                        .getId())
                                        .isEqualTo(agentId);

                        assertThat(assignedAfterRetry.getStatus())
                                        .isEqualTo(OPEN);

                        assertThat(assignedAfterRetry.getVersion())
                                        .isEqualTo(
                                                        assignmentBefore.getVersion() + 1);

                        assertThat(assignmentHistoryRepository
                                        .countByTicket_Id(unassignedTicketId))
                                        .isEqualTo(1);

                        assertThat(statusHistoryRepository
                                        .countByTicket_Id(unassignedTicketId))
                                        .isZero();
                }
        }

        private void assertDuplicateTransitionResults(
                        WorkerResults<TicketStatusUpdateResponse> results,
                        TicketStatus previousStatus,
                        TicketStatus targetStatus) {

                List<TicketStatusUpdateResponse> responses = List.of(results.first(), results.second());

                assertThat(responses)
                                .extracting(TicketStatusUpdateResponse::changed)
                                .containsExactlyInAnyOrder(true, false);

                assertThat(responses).allSatisfy(response -> {

                        assertThat(response.ticketId())
                                        .isEqualTo(ticketId);

                        assertThat(response.status())
                                        .isEqualTo(targetStatus);

                        if (response.changed()) {

                                assertThat(response.previousStatus())
                                                .isEqualTo(previousStatus);

                                assertThat(response.message())
                                                .isEqualTo(
                                                                "Ticket status updated successfully");

                        } else {

                                assertThat(response.previousStatus())
                                                .isEqualTo(targetStatus);

                                assertThat(response.message())
                                                .isEqualTo(
                                                                "Ticket already has the requested status");
                        }
                });
        }

        private void assertPersistedTransition(
                        TicketStatus expectedPreviousStatus,
                        TicketStatus expectedStatus,
                        long versionBefore,
                        long historyCountBefore) {

                var ticket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(ticket.getStatus())
                                .isEqualTo(expectedStatus);

                assertThat(ticket.getVersion())
                                .isEqualTo(versionBefore + 1);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(historyCountBefore + 1);

                var latestHistory = statusHistoryRepository
                                .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                                                ticketId)
                                .orElseThrow();

                assertThat(latestHistory.getPreviousStatus())
                                .isEqualTo(expectedPreviousStatus);

                assertThat(latestHistory.getNewStatus())
                                .isEqualTo(expectedStatus);
        }

        private TicketStatusUpdateResponse changeStatusWithTimeout(
                        Long targetTicketId,
                        TicketStatus targetStatus,
                        User actor) {

                return new TransactionTemplate(transactionManager)
                                .execute(transaction -> {

                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                                        jdbcTemplate.execute(
                                                        "SET LOCAL lock_timeout = '10s'");

                                        jdbcTemplate.execute(
                                                        "SET LOCAL statement_timeout = '15s'");

                                        return changeStatus(
                                                        targetTicketId,
                                                        targetStatus,
                                                        actor);
                                });
        }

        @Test
        void shouldApplyConcurrentDuplicateOpenTransitionOnlyOnce()
                        throws Exception {

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCountBefore = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator),
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator));

                assertDuplicateTransitionResults(
                                results,
                                OPEN,
                                IN_PROGRESS);

                assertPersistedTransition(
                                OPEN,
                                IN_PROGRESS,
                                before.getVersion(),
                                historyCountBefore);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldApplyConcurrentDuplicatePendingTransitionOnlyOnce()
                        throws Exception {

                changeStatus(
                                ticketId,
                                IN_PROGRESS,
                                administrator);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCountBefore = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                PENDING,
                                                administrator),
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                PENDING,
                                                administrator));

                assertDuplicateTransitionResults(
                                results,
                                IN_PROGRESS,
                                PENDING);

                assertPersistedTransition(
                                IN_PROGRESS,
                                PENDING,
                                before.getVersion(),
                                historyCountBefore);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);
        }

        @Test
        void shouldResolveConcurrentDuplicateRequestsOnlyOnce()
                        throws Exception {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);

                changeStatus(
                                ticketId,
                                IN_PROGRESS,
                                administrator);

                assertAgentWorkload(agentId, 1);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCountBefore = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                RESOLVED,
                                                administrator),
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                RESOLVED,
                                                administrator));

                assertDuplicateTransitionResults(
                                results,
                                IN_PROGRESS,
                                RESOLVED);

                assertPersistedTransition(
                                IN_PROGRESS,
                                RESOLVED,
                                before.getVersion(),
                                historyCountBefore);

                assertAgentWorkload(agentId, 0);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getAssignedAgent().getId())
                                .isEqualTo(agentId);

                assertThat(after.getAssignedAt())
                                .isEqualTo(before.getAssignedAt());

                assertThat(after.getAssignmentType())
                                .isEqualTo(before.getAssignmentType());

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldCloseConcurrentDuplicateRequestsOnlyOnce()
                        throws Exception {

                resolveTicket(ticketId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCountBefore = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                CLOSED,
                                                administrator),
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                CLOSED,
                                                administrator));

                assertDuplicateTransitionResults(
                                results,
                                RESOLVED,
                                CLOSED);

                assertPersistedTransition(
                                RESOLVED,
                                CLOSED,
                                before.getVersion(),
                                historyCountBefore);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .isTerminal())
                                .isTrue();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(3);
        }

        private record TransitionOutcome(
                        TicketStatus requestedStatus,
                        TicketStatusUpdateResponse response,
                        String conflictMessage) {

                boolean succeeded() {
                        return response != null;
                }

                boolean conflicted() {
                        return conflictMessage != null;
                }
        }

        private TransitionOutcome attemptTransition(
                        Long targetTicketId,
                        TicketStatus targetStatus,
                        User actor) {

                try {

                        TicketStatusUpdateResponse response = changeStatusWithTimeout(
                                        targetTicketId,
                                        targetStatus,
                                        actor);

                        return new TransitionOutcome(
                                        targetStatus,
                                        response,
                                        null);

                } catch (TicketLifecycleConflictException exception) {

                        return new TransitionOutcome(
                                        targetStatus,
                                        null,
                                        exception.getMessage());
                }
        }

        private TicketStatus assertCompetingTransitionResults(
                        WorkerResults<TransitionOutcome> results,
                        TicketStatus initialStatus) {

                List<TransitionOutcome> outcomes = List.of(results.first(), results.second());

                assertThat(outcomes)
                                .filteredOn(TransitionOutcome::succeeded)
                                .hasSize(1);

                assertThat(outcomes)
                                .filteredOn(TransitionOutcome::conflicted)
                                .hasSize(1);

                TransitionOutcome winner = outcomes.stream()
                                .filter(TransitionOutcome::succeeded)
                                .findFirst()
                                .orElseThrow();

                TransitionOutcome loser = outcomes.stream()
                                .filter(TransitionOutcome::conflicted)
                                .findFirst()
                                .orElseThrow();

                assertThat(winner.response().changed())
                                .isTrue();

                assertThat(winner.response().previousStatus())
                                .isEqualTo(initialStatus);

                assertThat(winner.response().status())
                                .isEqualTo(winner.requestedStatus());

                assertThat(loser.response())
                                .isNull();

                assertThat(loser.conflictMessage())
                                .isEqualTo(
                                                "Invalid ticket status transition from "
                                                                + winner.requestedStatus()
                                                                + " to "
                                                                + loser.requestedStatus());

                return winner.requestedStatus();
        }

        private Long prepareTwoResolvedTickets(Long agentId) {

                assignTicket(ticketId, agentId);

                resolveTicket(ticketId);

                assertAgentWorkload(agentId, 0);

                Long secondTicketId = createAdditionalTicket(
                                "Second resolved concurrency ticket");

                assignTicket(secondTicketId, agentId);

                resolveTicket(secondTicketId);

                assertAgentWorkload(agentId, 0);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(RESOLVED);

                assertThat(ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(RESOLVED);

                return secondTicketId;
        }

        private <T> T executeWithDatabaseTimeout(
                        Supplier<T> operation) {

                return new TransactionTemplate(transactionManager)
                                .execute(transaction -> {

                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                                        jdbcTemplate.execute(
                                                        "SET LOCAL lock_timeout = '10s'");

                                        jdbcTemplate.execute(
                                                        "SET LOCAL statement_timeout = '15s'");

                                        return operation.get();
                                });
        }

        private void assertReopeningState(
                        Long targetTicketId,
                        Long expectedAgentId,
                        boolean reopened) {

                var ticket = ticketRepository
                                .findById(targetTicketId)
                                .orElseThrow();

                assertThat(ticket.getStatus())
                                .isEqualTo(
                                                reopened ? IN_PROGRESS : RESOLVED);

                assertThat(ticket.isAssigned())
                                .isTrue();

                assertThat(ticket.getAssignedAgent().getId())
                                .isEqualTo(expectedAgentId);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(targetTicketId))
                                .isEqualTo(reopened ? 3L : 2L);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(targetTicketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldAllowOnlyOneConcurrentReopeningWhenCapacityIsLimited()
                        throws Exception {

                Long agentId = createAgent(1);

                Long secondTicketId = prepareTwoResolvedTickets(agentId);

                var firstBefore = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var secondBefore = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                WorkerResults<TransitionOutcome> results = executeConcurrently(
                                () -> attemptTransition(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator),
                                () -> attemptTransition(
                                                secondTicketId,
                                                IN_PROGRESS,
                                                administrator));

                List<TransitionOutcome> outcomes = List.of(results.first(), results.second());

                assertThat(outcomes)
                                .filteredOn(TransitionOutcome::succeeded)
                                .hasSize(1);

                assertThat(outcomes)
                                .filteredOn(TransitionOutcome::conflicted)
                                .hasSize(1);

                assertThat(outcomes)
                                .filteredOn(TransitionOutcome::conflicted)
                                .allSatisfy(outcome -> assertThat(outcome.conflictMessage())
                                                .isEqualTo(
                                                                "Assigned agent has reached "
                                                                                + "maximum active ticket capacity"));

                assertThat(outcomes)
                                .filteredOn(TransitionOutcome::succeeded)
                                .allSatisfy(outcome -> assertThat(outcome.response().changed())
                                                .isTrue());

                assertAgentWorkload(agentId, 1);

                assertReopeningState(
                                ticketId,
                                agentId,
                                results.first().succeeded());

                assertReopeningState(
                                secondTicketId,
                                agentId,
                                results.second().succeeded());

                var firstAfter = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var secondAfter = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                assertThat(firstAfter.getVersion())
                                .isEqualTo(firstBefore.getVersion()
                                                + (results.first().succeeded() ? 1 : 0));

                assertThat(secondAfter.getVersion())
                                .isEqualTo(secondBefore.getVersion()
                                                + (results.second().succeeded() ? 1 : 0));
        }

        @Test
        void shouldAllowBothConcurrentReopeningsWhenCapacityIsAvailable()
                        throws Exception {

                Long agentId = createAgent(2);

                Long secondTicketId = prepareTwoResolvedTickets(agentId);

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator),
                                () -> changeStatusWithTimeout(
                                                secondTicketId,
                                                IN_PROGRESS,
                                                administrator));

                assertThat(List.of(
                                results.first(),
                                results.second()))
                                .allSatisfy(response -> {

                                        assertThat(response.changed())
                                                        .isTrue();

                                        assertThat(response.previousStatus())
                                                        .isEqualTo(RESOLVED);

                                        assertThat(response.status())
                                                        .isEqualTo(IN_PROGRESS);

                                        assertThat(response.assignedAgentId())
                                                        .isEqualTo(agentId);
                                });

                assertAgentWorkload(agentId, 2);

                assertReopeningState(ticketId, agentId, true);

                assertReopeningState(secondTicketId, agentId, true);
        }

        private record CapacityOperationOutcome(
                        String operation,
                        boolean changed,
                        String rejectionMessage) {
        }

        private CapacityOperationOutcome attemptReopening(
                        Long targetTicketId) {

                TransitionOutcome outcome = attemptTransition(
                                targetTicketId,
                                IN_PROGRESS,
                                administrator);

                return new CapacityOperationOutcome(
                                "REOPEN",
                                outcome.succeeded()
                                                && outcome.response().changed(),
                                outcome.conflictMessage());
        }

        private CapacityOperationOutcome attemptAutomaticAssignment(
                        Long targetTicketId) {

                TicketAssignmentResponse response = ticketAssignmentService.autoAssign(
                                targetTicketId,
                                null);

                if (response.assigned()) {

                        assertThat(response.changed())
                                        .isTrue();

                        return new CapacityOperationOutcome(
                                        "AUTO_ASSIGN",
                                        true,
                                        null);
                }

                assertThat(response.changed())
                                .isFalse();

                assertThat(response.message())
                                .isNotBlank();

                return new CapacityOperationOutcome(
                                "AUTO_ASSIGN",
                                false,
                                response.message());
        }

        @Test
        void shouldPreventCapacityOverflowBetweenReopeningAndAutoAssignment()
                        throws Exception {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);

                resolveTicket(ticketId);

                Long unassignedTicketId = createAdditionalTicket(
                                "Concurrent automatic assignment ticket");

                assertAgentWorkload(agentId, 0);

                WorkerResults<CapacityOperationOutcome> results = executeConcurrently(
                                () -> attemptReopening(ticketId),
                                () -> attemptAutomaticAssignment(
                                                unassignedTicketId));

                assertThat(List.of(
                                results.first(),
                                results.second()))
                                .extracting(CapacityOperationOutcome::changed)
                                .containsExactlyInAnyOrder(true, false);

                assertAgentWorkload(agentId, 1);

                boolean reopened = results.first().changed();

                boolean assigned = results.second().changed();

                assertReopeningState(
                                ticketId,
                                agentId,
                                reopened);

                var assignmentTicket = ticketRepository
                                .findById(unassignedTicketId)
                                .orElseThrow();

                assertThat(assignmentTicket.getStatus())
                                .isEqualTo(OPEN);

                assertThat(assignmentTicket.isAssigned())
                                .isEqualTo(assigned);

                if (assigned) {

                        assertThat(assignmentTicket
                                        .getAssignedAgent()
                                        .getId())
                                        .isEqualTo(agentId);
                }

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(unassignedTicketId))
                                .isEqualTo(assigned ? 1L : 0L);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(unassignedTicketId))
                                .isZero();

                if (!reopened) {

                        assertThat(results.first().rejectionMessage())
                                        .isEqualTo(
                                                        "Assigned agent has reached "
                                                                        + "maximum active ticket capacity");
                }

                if (!assigned) {

                        assertThat(results.second().rejectionMessage())
                                        .isNotBlank();
                }
        }

        @Test
        void shouldRevalidateCapacityAfterWaitingForAgentLock()
                        throws Exception {

                Long agentId = createAgent(1);

                Long secondTicketId = prepareTwoResolvedTickets(agentId);

                var secondBefore = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                CountDownLatch firstReopeningApplied = new CountDownLatch(1);

                CountDownLatch secondTransactionStarted = new CountDownLatch(1);

                AtomicInteger firstBackendPid = new AtomicInteger();

                AtomicInteger secondBackendPid = new AtomicInteger();

                WorkerResults<TransitionOutcome> results = executeConcurrently(

                                // FIRST WORKER
                                () -> executeWithDatabaseTimeout(() -> {

                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                                        firstBackendPid.set(
                                                        jdbcTemplate.queryForObject(
                                                                        "SELECT pg_backend_pid()",
                                                                        Integer.class));

                                        TicketStatusUpdateResponse response = changeStatus(
                                                        ticketId,
                                                        IN_PROGRESS,
                                                        administrator);

                                        assertThat(response.changed())
                                                        .isTrue();

                                        firstReopeningApplied.countDown();

                                        awaitSignal(
                                                        secondTransactionStarted,
                                                        "Second reopening transaction");

                                        awaitDatabaseLockContention(
                                                        secondBackendPid.get(),
                                                        firstBackendPid.get());

                                        return new TransitionOutcome(
                                                        IN_PROGRESS,
                                                        response,
                                                        null);
                                }),

                                // SECOND WORKER
                                () -> {

                                        awaitSignal(
                                                        firstReopeningApplied,
                                                        "First uncommitted reopening");

                                        try {

                                                return executeWithDatabaseTimeout(
                                                                () -> {

                                                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(
                                                                                        dataSource);

                                                                        secondBackendPid.set(
                                                                                        jdbcTemplate.queryForObject(
                                                                                                        "SELECT pg_backend_pid()",
                                                                                                        Integer.class));

                                                                        secondTransactionStarted
                                                                                        .countDown();

                                                                        TicketStatusUpdateResponse response = changeStatus(
                                                                                        secondTicketId,
                                                                                        IN_PROGRESS,
                                                                                        administrator);

                                                                        return new TransitionOutcome(
                                                                                        IN_PROGRESS,
                                                                                        response,
                                                                                        null);
                                                                });

                                        } catch (TicketLifecycleConflictException exception) {

                                                return new TransitionOutcome(
                                                                IN_PROGRESS,
                                                                null,
                                                                exception.getMessage());
                                        }
                                });

                assertThat(firstBackendPid.get())
                                .isPositive();

                assertThat(secondBackendPid.get())
                                .isPositive()
                                .isNotEqualTo(firstBackendPid.get());

                assertThat(results.first().succeeded())
                                .isTrue();

                assertThat(results.first().response().changed())
                                .isTrue();

                assertThat(results.second().conflicted())
                                .isTrue();

                assertThat(results.second().conflictMessage())
                                .isEqualTo(
                                                "Assigned agent has reached "
                                                                + "maximum active ticket capacity");

                assertAgentWorkload(agentId, 1);

                assertReopeningState(ticketId, agentId, true);

                assertReopeningState(
                                secondTicketId,
                                agentId,
                                false);

                var secondAfter = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                assertThat(secondAfter.getVersion())
                                .isEqualTo(secondBefore.getVersion());

                assertThat(secondAfter.getUpdatedAt())
                                .isEqualTo(secondBefore.getUpdatedAt());
        }

        private void awaitDatabaseLockContention(
                        int blockedPid,
                        int blockingPid) {

                JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                long deadline = System.nanoTime()
                                + Duration.ofSeconds(5).toNanos();

                while (System.nanoTime() < deadline) {

                        Boolean blocked = jdbcTemplate.queryForObject(
                                        """
                                                        SELECT ? = ANY(pg_blocking_pids(?))
                                                        """,
                                        Boolean.class,
                                        blockingPid,
                                        blockedPid);

                        if (Boolean.TRUE.equals(blocked)) {
                                return;
                        }

                        if (Thread.currentThread().isInterrupted()) {

                                throw new IllegalStateException(
                                                "Lock observation interrupted");
                        }

                        LockSupport.parkNanos(
                                        TimeUnit.MILLISECONDS.toNanos(20));
                }

                throw new IllegalStateException(
                                "Expected PostgreSQL lock contention "
                                                + "was not observed");
        }

        @Test
        void shouldWaitForTicketLockAndRevalidateDuplicateTransition()
                        throws Exception {

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCountBefore = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                CountDownLatch firstTransitionApplied = new CountDownLatch(1);

                CountDownLatch secondTransactionStarted = new CountDownLatch(1);

                AtomicInteger firstBackendPid = new AtomicInteger();

                AtomicInteger secondBackendPid = new AtomicInteger();

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(

                                // FIRST WORKER
                                () -> new TransactionTemplate(
                                                transactionManager)
                                                .execute(transaction -> {

                                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                                                        jdbcTemplate.execute(
                                                                        "SET LOCAL lock_timeout = '10s'");

                                                        jdbcTemplate.execute(
                                                                        "SET LOCAL statement_timeout = '15s'");

                                                        firstBackendPid.set(
                                                                        jdbcTemplate.queryForObject(
                                                                                        "SELECT pg_backend_pid()",
                                                                                        Integer.class));

                                                        TicketStatusUpdateResponse response = changeStatus(
                                                                        ticketId,
                                                                        IN_PROGRESS,
                                                                        administrator);

                                                        firstTransitionApplied.countDown();

                                                        awaitSignal(
                                                                        secondTransactionStarted,
                                                                        "Second transaction start");

                                                        awaitDatabaseLockContention(
                                                                        secondBackendPid.get(),
                                                                        firstBackendPid.get());

                                                        // Commit occurs when this
                                                        // transaction callback returns.
                                                        return response;
                                                }),

                                // SECOND WORKER
                                () -> {

                                        awaitSignal(
                                                        firstTransitionApplied,
                                                        "First uncommitted transition");

                                        return new TransactionTemplate(
                                                        transactionManager)
                                                        .execute(transaction -> {

                                                                JdbcTemplate jdbcTemplate = new JdbcTemplate(
                                                                                dataSource);

                                                                jdbcTemplate.execute(
                                                                                "SET LOCAL lock_timeout = '10s'");

                                                                jdbcTemplate.execute(
                                                                                "SET LOCAL statement_timeout = '15s'");

                                                                secondBackendPid.set(
                                                                                jdbcTemplate.queryForObject(
                                                                                                "SELECT pg_backend_pid()",
                                                                                                Integer.class));

                                                                secondTransactionStarted.countDown();

                                                                return changeStatus(
                                                                                ticketId,
                                                                                IN_PROGRESS,
                                                                                administrator);
                                                        });
                                });

                assertThat(firstBackendPid.get())
                                .isPositive();

                assertThat(secondBackendPid.get())
                                .isPositive()
                                .isNotEqualTo(firstBackendPid.get());

                assertThat(results.first().changed())
                                .isTrue();

                assertThat(results.second().changed())
                                .isFalse();

                assertDuplicateTransitionResults(
                                results,
                                OPEN,
                                IN_PROGRESS);

                assertPersistedTransition(
                                OPEN,
                                IN_PROGRESS,
                                before.getVersion(),
                                historyCountBefore);
        }

        private Long createAdditionalTicket(String subject) {

                return fixtures.createUnassignedTicket(
                                customerId,
                                subject,
                                TicketCategory.TECHNICAL_SUPPORT);
        }

        @Test
        void shouldSerializeCompetingPendingAndResolvedTransitions()
                        throws Exception {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);

                changeStatus(
                                ticketId,
                                IN_PROGRESS,
                                administrator);

                assertAgentWorkload(agentId, 1);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCountBefore = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                WorkerResults<TransitionOutcome> results = executeConcurrently(
                                () -> attemptTransition(
                                                ticketId,
                                                PENDING,
                                                administrator),
                                () -> attemptTransition(
                                                ticketId,
                                                RESOLVED,
                                                administrator));

                TicketStatus winningStatus = assertCompetingTransitionResults(
                                results,
                                IN_PROGRESS);

                assertThat(winningStatus)
                                .isIn(PENDING, RESOLVED);

                assertPersistedTransition(
                                IN_PROGRESS,
                                winningStatus,
                                before.getVersion(),
                                historyCountBefore);

                if (winningStatus == PENDING) {

                        assertAgentWorkload(agentId, 1);

                } else {

                        assertAgentWorkload(agentId, 0);
                }

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldSerializeCompetingCloseAndReopenTransitions()
                        throws Exception {

                Long agentId = createAgent(1);

                assignTicket(ticketId, agentId);

                resolveTicket(ticketId);

                assertAgentWorkload(agentId, 0);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCountBefore = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                WorkerResults<TransitionOutcome> results = executeConcurrently(
                                () -> attemptTransition(
                                                ticketId,
                                                CLOSED,
                                                administrator),
                                () -> attemptTransition(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator));

                TicketStatus winningStatus = assertCompetingTransitionResults(
                                results,
                                RESOLVED);

                assertThat(winningStatus)
                                .isIn(CLOSED, IN_PROGRESS);

                assertPersistedTransition(
                                RESOLVED,
                                winningStatus,
                                before.getVersion(),
                                historyCountBefore);

                if (winningStatus == CLOSED) {

                        assertAgentWorkload(agentId, 0);

                } else {

                        assertAgentWorkload(agentId, 1);
                }

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        private void awaitSignal(
                        CountDownLatch latch,
                        String description) {

                try {

                        if (!latch.await(10, TimeUnit.SECONDS)) {

                                throw new IllegalStateException(
                                                "Timed out waiting for: "
                                                                + description);
                        }

                } catch (InterruptedException exception) {

                        Thread.currentThread().interrupt();

                        throw new IllegalStateException(
                                        "Interrupted while waiting for: "
                                                        + description,
                                        exception);
                }
        }

        private <T> WorkerResults<T> executeConcurrently(
                        Callable<T> firstOperation,
                        Callable<T> secondOperation) throws Exception {

                CyclicBarrier startBarrier = new CyclicBarrier(2);

                try (RoutingConcurrencyCoordinator coordinator = new RoutingConcurrencyCoordinator(
                                WORKER_TIMEOUT)) {

                        Future<T> firstFuture = coordinator.submit(
                                        Worker.FIRST,
                                        () -> {

                                                startBarrier.await(
                                                                10,
                                                                TimeUnit.SECONDS);

                                                return firstOperation.call();
                                        });

                        Future<T> secondFuture = coordinator.submit(
                                        Worker.SECOND,
                                        () -> {

                                                startBarrier.await(
                                                                10,
                                                                TimeUnit.SECONDS);

                                                return secondOperation.call();
                                        });

                        return coordinator.awaitResults(
                                        firstFuture,
                                        secondFuture);
                }
        }

        private TicketStatusUpdateResponse changeStatus(
                        Long targetTicketId,
                        TicketStatus targetStatus,
                        User actor) {

                return lifecycleService.updateStatus(
                                targetTicketId,
                                new UpdateTicketStatusRequest(
                                                targetStatus,
                                                "Concurrency transition to "
                                                                + targetStatus.name()),
                                actor);
        }

        private Long createAgent(int capacity) {

                return fixtures.createAgent(
                                "Concurrency Agent",
                                Set.of(TicketCategory.TECHNICAL_SUPPORT),
                                capacity,
                                AgentAvailability.AVAILABLE);
        }

        private void assignTicket(
                        Long targetTicketId,
                        Long agentId) {

                ticketAssignmentService.assignManually(
                                targetTicketId,
                                new AssignTicketRequest(
                                                agentId,
                                                "Concurrency test assignment"),
                                administrator);
        }

        private Long getWorkerTransactionId() {

                return new TransactionTemplate(transactionManager)
                                .execute(status -> {

                                        assertThat(TransactionSynchronizationManager
                                                        .isActualTransactionActive())
                                                        .isTrue();

                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                                        return jdbcTemplate.queryForObject(
                                                        "SELECT txid_current()",
                                                        Long.class);
                                });
        }

        @Test
        void shouldExecuteWorkersInIndependentDatabaseTransactions()
                        throws Exception {

                WorkerResults<Long> results = executeConcurrently(
                                this::getWorkerTransactionId,
                                this::getWorkerTransactionId);

                assertThat(results.first())
                                .isNotNull()
                                .isPositive();

                assertThat(results.second())
                                .isNotNull()
                                .isPositive();

                assertThat(results.first())
                                .isNotEqualTo(results.second());

                assertThat(TransactionSynchronizationManager
                                .isActualTransactionActive())
                                .isFalse();
        }

        private void resolveTicket(Long targetTicketId) {

                changeStatus(
                                targetTicketId,
                                IN_PROGRESS,
                                administrator);

                changeStatus(
                                targetTicketId,
                                RESOLVED,
                                administrator);
        }

        private void assertAgentWorkload(
                        Long agentId,
                        long expectedWorkload) {

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(expectedWorkload);
        }

        @Test
        void shouldPropagateWorkerFailureToTestThread() {

                assertThatThrownBy(() -> executeConcurrently(
                                () -> {
                                        throw new IllegalStateException(
                                                        "Expected worker failure");
                                },
                                () -> "Second worker result"))
                                .hasRootCauseInstanceOf(
                                                IllegalStateException.class)
                                .hasRootCauseMessage(
                                                "Expected worker failure");
        }

        @Test
        void shouldTerminateCoordinatorAfterWorkerCompletion()
                        throws Exception {

                RoutingConcurrencyCoordinator coordinator = new RoutingConcurrencyCoordinator(
                                WORKER_TIMEOUT);

                try (coordinator) {

                        Future<Integer> first = coordinator.submit(
                                        Worker.FIRST,
                                        () -> 1);

                        Future<Integer> second = coordinator.submit(
                                        Worker.SECOND,
                                        () -> 2);

                        WorkerResults<Integer> results = coordinator.awaitResults(
                                        first,
                                        second);

                        assertThat(results.first()).isEqualTo(1);

                        assertThat(results.second()).isEqualTo(2);

                        assertThat(coordinator.getUnfinishedTaskCount())
                                        .isZero();
                }

                assertThat(coordinator.isExecutorShutdown())
                                .isTrue();

                assertThat(coordinator.isExecutorTerminated())
                                .isTrue();

                assertThat(coordinator.getUnfinishedTaskCount())
                                .isZero();
        }

        @Test
        void shouldInitializeConcurrencyTestFixtures() {

                PostgreSQLIntegrationTestSupport
                                .verifyIsolatedDatabase(dataSource);

                assertThat(TransactionSynchronizationManager
                                .isActualTransactionActive())
                                .isFalse();

                assertThat(administrator.getId())
                                .isNotNull();

                var ticket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(ticket.getStatus())
                                .isEqualTo(OPEN);

                assertThat(ticket.isAssigned())
                                .isFalse();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldExecuteOperationsOnIndependentWorkerThreads()
                        throws Exception {

                long testThreadId = Thread.currentThread().threadId();

                WorkerResults<Long> results = executeConcurrently(
                                () -> Thread.currentThread().threadId(),
                                () -> Thread.currentThread().threadId());

                assertThat(results.first())
                                .isNotEqualTo(results.second());

                assertThat(results.first())
                                .isNotEqualTo(testThreadId);

                assertThat(results.second())
                                .isNotEqualTo(testThreadId);
        }

        @AfterEach
        void tearDown() {

                try {

                        if (fixtures != null) {
                                fixtures.cleanDatabase();
                        }

                } finally {

                        committedEventRecorder.clear();
                }
        }

        private List<TicketStatusChangedEvent> getCommittedEvents() {

                return committedEventRecorder.getEvents();
        }

        private List<TicketStatusChangedEvent> getCommittedEventsForTicket(Long targetTicketId) {

                return getCommittedEvents()
                                .stream()
                                .filter(event -> event.ticketId().equals(targetTicketId))
                                .toList();
        }

        private void assertCommittedEventMatchesHistory(
                        TicketStatusChangedEvent event) {

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(transaction -> {

                                        var ticket = ticketRepository
                                                        .findById(event.ticketId())
                                                        .orElseThrow();

                                        var history = statusHistoryRepository
                                                        .findById(event.statusHistoryId())
                                                        .orElseThrow();

                                        assertThat(event.ticketId())
                                                        .isEqualTo(
                                                                        history.getTicket().getId());

                                        assertThat(event.ticketNumber())
                                                        .isEqualTo(
                                                                        ticket.getTicketNumber());

                                        assertThat(event.previousStatus())
                                                        .isEqualTo(
                                                                        history.getPreviousStatus());

                                        assertThat(event.newStatus())
                                                        .isEqualTo(
                                                                        history.getNewStatus());

                                        assertThat(event.performedByUserId())
                                                        .isEqualTo(
                                                                        history.getPerformedBy().getId());

                                        assertThat(event.reason())
                                                        .isEqualTo(history.getReason());

                                        Long assignedAgentId = ticket.isAssigned()
                                                        ? ticket.getAssignedAgent().getId()
                                                        : null;

                                        assertThat(event.assignedAgentId())
                                                        .isEqualTo(assignedAgentId);

                                        long timestampDifference = Math.abs(ChronoUnit.MICROS.between(
                                                        event.occurredAt(),
                                                        history.getCreatedAt()));

                                        assertThat(timestampDifference)
                                                        .isLessThanOrEqualTo(1L);
                                });
        }

        private void assertUniqueCommittedHistoryIds() {

                assertThat(getCommittedEvents())
                                .extracting(
                                                TicketStatusChangedEvent::statusHistoryId)
                                .doesNotHaveDuplicates();
        }

        @Test
        void shouldDeliverOnlyOneCommittedEventForConcurrentDuplicateTransitions()
                        throws Exception {

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator),
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator));

                assertDuplicateTransitionResults(
                                results,
                                OPEN,
                                IN_PROGRESS);

                assertPersistedTransition(
                                OPEN,
                                IN_PROGRESS,
                                before.getVersion(),
                                0L);

                List<TicketStatusChangedEvent> events = getCommittedEvents();

                assertThat(events).hasSize(1);

                TicketStatusChangedEvent event = events.getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(ticketId);

                assertThat(event.previousStatus())
                                .isEqualTo(OPEN);

                assertThat(event.newStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(event.performedByUserId())
                                .isEqualTo(administrator.getId());

                assertThat(event.assignedAgentId())
                                .isNull();

                assertCommittedEventMatchesHistory(event);

                assertUniqueCommittedHistoryIds();
        }

        @Test
        void shouldDeliverEventOnlyForWinningCompetingTransition()
                        throws Exception {

                changeStatus(
                                ticketId,
                                IN_PROGRESS,
                                administrator);

                committedEventRecorder.clear();

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<TransitionOutcome> results = executeConcurrently(
                                () -> attemptTransition(
                                                ticketId,
                                                PENDING,
                                                administrator),
                                () -> attemptTransition(
                                                ticketId,
                                                RESOLVED,
                                                administrator));

                TicketStatus winningStatus = assertCompetingTransitionResults(
                                results,
                                IN_PROGRESS);

                assertPersistedTransition(
                                IN_PROGRESS,
                                winningStatus,
                                before.getVersion(),
                                1L);

                List<TicketStatusChangedEvent> events = getCommittedEvents();

                assertThat(events).hasSize(1);

                TicketStatusChangedEvent event = events.getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(ticketId);

                assertThat(event.previousStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(event.newStatus())
                                .isEqualTo(winningStatus);

                assertCommittedEventMatchesHistory(event);

                assertUniqueCommittedHistoryIds();
        }

        @Test
        void shouldDeliverEventOnlyForSuccessfulConcurrentReopening()
                        throws Exception {

                Long agentId = createAgent(1);

                Long secondTicketId = prepareTwoResolvedTickets(agentId);

                committedEventRecorder.clear();

                WorkerResults<TransitionOutcome> results = executeConcurrently(
                                () -> attemptTransition(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator),
                                () -> attemptTransition(
                                                secondTicketId,
                                                IN_PROGRESS,
                                                administrator));

                assertThat(List.of(
                                results.first(),
                                results.second()))
                                .filteredOn(TransitionOutcome::succeeded)
                                .hasSize(1);

                assertThat(List.of(
                                results.first(),
                                results.second()))
                                .filteredOn(TransitionOutcome::conflicted)
                                .hasSize(1);

                Long winningTicketId = results.first().succeeded()
                                ? ticketId
                                : secondTicketId;

                Long rejectedTicketId = results.first().succeeded()
                                ? secondTicketId
                                : ticketId;

                TransitionOutcome rejectedOutcome = results.first().conflicted()
                                ? results.first()
                                : results.second();

                assertThat(rejectedOutcome.conflictMessage())
                                .isEqualTo(
                                                "Assigned agent has reached "
                                                                + "maximum active ticket capacity");

                assertAgentWorkload(agentId, 1);

                assertReopeningState(
                                winningTicketId,
                                agentId,
                                true);

                assertReopeningState(
                                rejectedTicketId,
                                agentId,
                                false);

                assertThat(getCommittedEvents()).hasSize(1);

                assertThat(getCommittedEventsForTicket(
                                rejectedTicketId))
                                .isEmpty();

                TicketStatusChangedEvent event = getCommittedEvents().getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(winningTicketId);

                assertThat(event.previousStatus())
                                .isEqualTo(RESOLVED);

                assertThat(event.newStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(event.assignedAgentId())
                                .isEqualTo(agentId);

                assertCommittedEventMatchesHistory(event);
        }

        @Test
        void shouldDeliverBothEventsForIndependentConcurrentTransitions()
                        throws Exception {

                Long secondTicketId = createAdditionalTicket(
                                "Independent concurrent lifecycle ticket");

                WorkerResults<TicketStatusUpdateResponse> results = executeConcurrently(
                                () -> changeStatusWithTimeout(
                                                ticketId,
                                                IN_PROGRESS,
                                                administrator),
                                () -> changeStatusWithTimeout(
                                                secondTicketId,
                                                IN_PROGRESS,
                                                administrator));

                assertThat(results.first().changed())
                                .isTrue();

                assertThat(results.second().changed())
                                .isTrue();

                assertThat(getCommittedEvents())
                                .hasSize(2);

                assertThat(getCommittedEvents())
                                .extracting(TicketStatusChangedEvent::ticketId)
                                .containsExactlyInAnyOrder(
                                                ticketId,
                                                secondTicketId);

                assertThat(getCommittedEventsForTicket(ticketId))
                                .hasSize(1);

                assertThat(getCommittedEventsForTicket(secondTicketId))
                                .hasSize(1);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(secondTicketId))
                                .isEqualTo(1);

                for (TicketStatusChangedEvent event : getCommittedEvents()) {

                        assertThat(event.previousStatus())
                                        .isEqualTo(OPEN);

                        assertThat(event.newStatus())
                                        .isEqualTo(IN_PROGRESS);

                        assertCommittedEventMatchesHistory(event);
                }

                assertUniqueCommittedHistoryIds();
        }

        private record RollbackTransitionOutcome(
                        TicketStatusUpdateResponse response,
                        boolean rolledBack) {
        }

        private WorkerResults<RollbackTransitionOutcome> executeControlledRollback(
                        Long firstTicketId,
                        Long secondTicketId,
                        TicketStatus targetStatus)
                        throws Exception {

                CountDownLatch firstTransitionApplied = new CountDownLatch(1);

                CountDownLatch secondTransactionStarted = new CountDownLatch(1);

                AtomicInteger firstBackendPid = new AtomicInteger();

                AtomicInteger secondBackendPid = new AtomicInteger();

                WorkerResults<RollbackTransitionOutcome> results = executeConcurrently(

                                // FIRST WORKER: rollback
                                () -> new TransactionTemplate(
                                                transactionManager)
                                                .execute(transaction -> {

                                                        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);

                                                        jdbcTemplate.execute(
                                                                        "SET LOCAL lock_timeout = '10s'");

                                                        jdbcTemplate.execute(
                                                                        "SET LOCAL statement_timeout = '15s'");

                                                        firstBackendPid.set(
                                                                        jdbcTemplate.queryForObject(
                                                                                        "SELECT pg_backend_pid()",
                                                                                        Integer.class));

                                                        TicketStatusUpdateResponse response = changeStatus(
                                                                        firstTicketId,
                                                                        targetStatus,
                                                                        administrator);

                                                        assertThat(response.changed())
                                                                        .isTrue();

                                                        assertThat(getCommittedEvents())
                                                                        .isEmpty();

                                                        firstTransitionApplied.countDown();

                                                        awaitSignal(
                                                                        secondTransactionStarted,
                                                                        "Second transaction start");

                                                        awaitDatabaseLockContention(
                                                                        secondBackendPid.get(),
                                                                        firstBackendPid.get());

                                                        assertThat(getCommittedEvents())
                                                                        .isEmpty();

                                                        transaction.setRollbackOnly();

                                                        return new RollbackTransitionOutcome(
                                                                        response,
                                                                        true);
                                                }),

                                // SECOND WORKER: commit
                                () -> {

                                        awaitSignal(
                                                        firstTransitionApplied,
                                                        "First uncommitted transition");

                                        return executeWithDatabaseTimeout(
                                                        () -> {

                                                                JdbcTemplate jdbcTemplate = new JdbcTemplate(
                                                                                dataSource);

                                                                secondBackendPid.set(
                                                                                jdbcTemplate.queryForObject(
                                                                                                "SELECT pg_backend_pid()",
                                                                                                Integer.class));

                                                                secondTransactionStarted
                                                                                .countDown();

                                                                TicketStatusUpdateResponse response = changeStatus(
                                                                                secondTicketId,
                                                                                targetStatus,
                                                                                administrator);

                                                                assertThat(response.changed())
                                                                                .isTrue();

                                                                assertThat(getCommittedEvents())
                                                                                .isEmpty();

                                                                return new RollbackTransitionOutcome(
                                                                                response,
                                                                                false);
                                                        });
                                });

                assertThat(firstBackendPid.get())
                                .isPositive();

                assertThat(secondBackendPid.get())
                                .isPositive()
                                .isNotEqualTo(firstBackendPid.get());

                assertThat(results.first().rolledBack())
                                .isTrue();

                assertThat(results.second().rolledBack())
                                .isFalse();

                return results;
        }

        @Test
        void shouldApplyWaitingTransitionAfterFirstTransactionRollsBack()
                        throws Exception {

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                WorkerResults<RollbackTransitionOutcome> results = executeControlledRollback(
                                ticketId,
                                ticketId,
                                IN_PROGRESS);

                assertThat(results.first().response().changed())
                                .isTrue();

                assertThat(results.second().response().changed())
                                .isTrue();

                assertThat(results.first()
                                .response().previousStatus())
                                .isEqualTo(OPEN);

                assertThat(results.second()
                                .response().previousStatus())
                                .isEqualTo(OPEN);

                assertPersistedTransition(
                                OPEN,
                                IN_PROGRESS,
                                before.getVersion(),
                                0L);

                assertThat(getCommittedEvents())
                                .hasSize(1);

                TicketStatusChangedEvent event = getCommittedEvents().getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(ticketId);

                assertThat(event.previousStatus())
                                .isEqualTo(OPEN);

                assertThat(event.newStatus())
                                .isEqualTo(IN_PROGRESS);

                assertCommittedEventMatchesHistory(event);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldRecoverAgentCapacityAfterConcurrentReopeningRollback()
                        throws Exception {

                Long agentId = createAgent(1);

                Long secondTicketId = prepareTwoResolvedTickets(agentId);

                committedEventRecorder.clear();

                var firstBefore = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var secondBefore = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                assertAgentWorkload(agentId, 0);

                WorkerResults<RollbackTransitionOutcome> results = executeControlledRollback(
                                ticketId,
                                secondTicketId,
                                IN_PROGRESS);

                assertThat(results.first().response().changed())
                                .isTrue();

                assertThat(results.second().response().changed())
                                .isTrue();

                assertReopeningState(
                                ticketId,
                                agentId,
                                false);

                assertReopeningState(
                                secondTicketId,
                                agentId,
                                true);

                var firstAfter = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var secondAfter = ticketRepository
                                .findById(secondTicketId)
                                .orElseThrow();

                assertThat(firstAfter.getVersion())
                                .isEqualTo(firstBefore.getVersion());

                assertThat(firstAfter.getUpdatedAt())
                                .isEqualTo(firstBefore.getUpdatedAt());

                assertThat(secondAfter.getVersion())
                                .isEqualTo(secondBefore.getVersion() + 1);

                assertAgentWorkload(agentId, 1);

                assertThat(getCommittedEvents())
                                .hasSize(1);

                assertThat(getCommittedEventsForTicket(ticketId))
                                .isEmpty();

                TicketStatusChangedEvent event = getCommittedEvents().getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(secondTicketId);

                assertThat(event.previousStatus())
                                .isEqualTo(RESOLVED);

                assertThat(event.newStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(event.assignedAgentId())
                                .isEqualTo(agentId);

                assertCommittedEventMatchesHistory(event);

                assertUniqueCommittedHistoryIds();
        }

}
