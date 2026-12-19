
package com.example.triage.ticket.application;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.infrastructure.AgentProfileRepository;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;
import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.TicketAssignmentTestFixtures;
import com.example.triage.ticket.api.dto.TicketStatusUpdateResponse;
import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketLifecycleConflictException;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;
import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;
import com.example.triage.identity.domain.Role;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import com.example.triage.ticket.api.dto.UnassignTicketRequest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.transaction.PlatformTransactionManager;

import com.example.triage.ticket.application.event.TicketStatusChangedEvent;

import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;

import java.util.List;

import javax.sql.DataSource;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.util.ArrayList;

import static com.example.triage.ticket.domain.TicketStatus.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.ticket.api.dto.AssignTicketRequest;
import com.example.triage.ticket.domain.TicketStatus;
import org.springframework.transaction.support.TransactionTemplate;
import java.util.Set;

@RecordApplicationEvents
@Import(TicketLifecycleServiceIntegrationTest.EventTestConfig.class)
class TicketLifecycleServiceIntegrationTest
                extends PostgreSQLIntegrationTestSupport {

        @TestConfiguration(proxyBeanMethods = false)
        static class EventTestConfig {

                @Bean
                CommittedLifecycleEventRecorder committedLifecycleEventRecorder() {

                        return new CommittedLifecycleEventRecorder();
                }
        }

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

        @Autowired
        private TicketLifecycleService lifecycleService;
        @Autowired
        private CommittedLifecycleEventRecorder committedEventRecorder;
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
        private ApplicationEvents applicationEvents;

        private TicketAssignmentTestFixtures fixtures;

        private Long ticketId;

        private User administrator;

        private User customer;

        @Autowired
        private TicketAssignmentService ticketAssignmentService;

        @Autowired
        private IntelligentRoutingService intelligentRoutingService;

        @BeforeEach
        void setUp() {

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

                Long customerId = fixtures.createCustomer("Lifecycle Customer");

                Long adminId = fixtures.createAdministrator("Lifecycle Admin");

                customer = userRepository
                                .findById(customerId)
                                .orElseThrow();

                administrator = userRepository
                                .findById(adminId)
                                .orElseThrow();

                ticketId = fixtures.createUnassignedTicket(
                                customerId,
                                "Lifecycle integration ticket",
                                TicketCategory.TECHNICAL_SUPPORT);
                committedEventRecorder.clear();
        }

        private List<TicketStatusChangedEvent> getCommittedEvents() {

                return committedEventRecorder.getEvents();
        }

        @AfterEach
        void tearDown() {

                if (fixtures != null) {
                        fixtures.cleanDatabase();
                }
        }

        private Long createAndAssignAgent(int capacity) {

                Long agentId = fixtures.createAgent(
                                "Lifecycle Capacity Agent",
                                Set.of(TicketCategory.TECHNICAL_SUPPORT),
                                capacity,
                                AgentAvailability.AVAILABLE);

                ticketAssignmentService.assignManually(
                                ticketId,
                                new AssignTicketRequest(
                                                agentId,
                                                "Lifecycle capacity test assignment"),
                                administrator);

                return agentId;
        }

        private List<TicketStatusChangedEvent> getLifecycleEvents() {

                return applicationEvents
                                .stream(TicketStatusChangedEvent.class)
                                .toList();
        }

        @Test
        void shouldDeliverEventAfterSuccessfulCommit() {

                assertThat(getLifecycleEvents()).isEmpty();
                assertThat(getCommittedEvents()).isEmpty();

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isTrue();

                var publishedEvents = getLifecycleEvents();
                var committedEvents = getCommittedEvents();

                assertThat(publishedEvents).hasSize(1);

                assertThat(committedEvents)
                                .containsExactlyElementsOf(publishedEvents);

                var event = committedEvents.getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(ticketId);

                assertThat(event.newStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(IN_PROGRESS);
        }

        @Test
        void shouldNotDeliverEventBeforeTransactionCommit() {

                TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

                transactionTemplate.executeWithoutResult(transaction -> {

                        var response = changeStatus(IN_PROGRESS);

                        assertThat(response.changed()).isTrue();

                        assertThat(getLifecycleEvents()).hasSize(1);

                        assertThat(getCommittedEvents()).isEmpty();
                });

                assertThat(getLifecycleEvents()).hasSize(1);

                assertThat(getCommittedEvents())
                                .containsExactlyElementsOf(getLifecycleEvents());

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(IN_PROGRESS);
        }

        @Test
        void shouldNotDeliverEventWhenTransactionRollsBack() {

                TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

                transactionTemplate.executeWithoutResult(transaction -> {

                        var response = changeStatus(IN_PROGRESS);

                        assertThat(response.changed()).isTrue();

                        assertThat(getLifecycleEvents()).hasSize(1);

                        assertThat(getCommittedEvents()).isEmpty();

                        transaction.setRollbackOnly();
                });

                assertThat(getLifecycleEvents()).hasSize(1);

                assertThat(getCommittedEvents()).isEmpty();

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(OPEN);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldRestoreTicketStateAndSuppressDeliveryAfterRollback() {

                Long agentId = createAndAssignAgent(5);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long statusHistoryBefore = statusHistoryRepository.countByTicket_Id(ticketId);

                long assignmentHistoryBefore = assignmentHistoryRepository.countByTicket_Id(ticketId);

                TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

                transactionTemplate.executeWithoutResult(transaction -> {

                        changeStatus(IN_PROGRESS);

                        changeStatus(RESOLVED);

                        assertThat(getLifecycleEvents()).hasSize(2);

                        assertThat(getCommittedEvents()).isEmpty();

                        assertThat(intelligentRoutingService
                                        .countActiveTickets(agentId))
                                        .isZero();

                        transaction.setRollbackOnly();
                });

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(before.getStatus())
                                .isEqualTo(OPEN);

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(after.isAssigned()).isTrue();

                assertThat(after.getAssignedAgent().getId())
                                .isEqualTo(agentId);

                assertThat(after.getAssignedAt())
                                .isEqualTo(before.getAssignedAt());

                assertThat(after.getAssignmentType())
                                .isEqualTo(before.getAssignmentType());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(statusHistoryBefore);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(assignmentHistoryBefore);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);

                assertThat(getLifecycleEvents()).hasSize(2);

                assertThat(getCommittedEvents()).isEmpty();
        }

        @Test
        void shouldDeliverMultipleLifecycleEventsAfterSingleCommit() {

                TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

                transactionTemplate.executeWithoutResult(transaction -> {

                        changeStatus(IN_PROGRESS);

                        changeStatus(PENDING);

                        changeStatus(IN_PROGRESS);

                        assertThat(getLifecycleEvents()).hasSize(3);

                        assertThat(getCommittedEvents()).isEmpty();
                });

                var committedEvents = getCommittedEvents();

                assertThat(committedEvents)
                                .hasSize(3)
                                .containsExactlyElementsOf(getLifecycleEvents());

                assertThat(committedEvents)
                                .extracting(TicketStatusChangedEvent::previousStatus)
                                .containsExactly(
                                                OPEN,
                                                IN_PROGRESS,
                                                PENDING);

                assertThat(committedEvents)
                                .extracting(TicketStatusChangedEvent::newStatus)
                                .containsExactly(
                                                IN_PROGRESS,
                                                PENDING,
                                                IN_PROGRESS);

                assertThat(committedEvents)
                                .extracting(TicketStatusChangedEvent::statusHistoryId)
                                .doesNotContainNull()
                                .doesNotHaveDuplicates();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(3);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(IN_PROGRESS);
        }

        @Test
        void shouldNotDeliverEventForSameStatusRequest() {

                changeStatus(IN_PROGRESS);

                var publishedBefore = getLifecycleEvents();
                var committedBefore = getCommittedEvents();

                assertThat(publishedBefore).hasSize(1);
                assertThat(committedBefore).hasSize(1);

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isFalse();

                assertThat(getLifecycleEvents())
                                .containsExactlyElementsOf(publishedBefore);

                assertThat(getCommittedEvents())
                                .containsExactlyElementsOf(committedBefore);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldPublishEventMatchingPersistedStatusHistory() {

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS,
                                                "   Started investigation   "),
                                administrator);

                var events = getLifecycleEvents();

                assertThat(events).hasSize(1);

                var event = events.getFirst();

                var ticket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var history = lifecycleService.getStatusHistory(
                                ticketId,
                                administrator);

                assertThat(history).hasSize(1);

                var persistedHistory = history.getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(persistedHistory.ticketId());

                assertThat(event.ticketNumber())
                                .isEqualTo(ticket.getTicketNumber());

                assertThat(event.statusHistoryId())
                                .isEqualTo(persistedHistory.id());

                assertThat(event.previousStatus())
                                .isEqualTo(persistedHistory.previousStatus());

                assertThat(event.newStatus())
                                .isEqualTo(persistedHistory.newStatus());

                assertThat(event.performedByUserId())
                                .isEqualTo(persistedHistory.performedByUserId());

                assertThat(event.reason())
                                .isEqualTo(persistedHistory.reason())
                                .isEqualTo("Started investigation");

                assertThat(event.occurredAt())
                                .isCloseTo(
                                                persistedHistory.createdAt(),
                                                org.assertj.core.api.Assertions.within(
                                                                1,
                                                                java.time.temporal.ChronoUnit.MICROS));
        }

        @Test
        void shouldPublishEventWithAssignedAgentAndActor() {

                Long agentId = createAndAssignAgent(5);

                User agent = getAgentUser(agentId);

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS,
                                                "Agent started investigation"),
                                agent);

                var events = getLifecycleEvents();

                assertThat(events).hasSize(1);

                var event = events.getFirst();

                assertThat(event.ticketId())
                                .isEqualTo(ticketId);

                assertThat(event.assignedAgentId())
                                .isEqualTo(agentId);

                assertThat(event.performedByUserId())
                                .isEqualTo(agent.getId());

                assertThat(event.previousStatus())
                                .isEqualTo(OPEN);

                assertThat(event.newStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(event.reason())
                                .isEqualTo("Agent started investigation");
        }

        @Test
        void shouldPublishCorrectEventsForCompleteLifecycle() {

                changeStatus(IN_PROGRESS);
                changeStatus(PENDING);
                changeStatus(IN_PROGRESS);
                changeStatus(RESOLVED);
                changeStatus(IN_PROGRESS);
                changeStatus(RESOLVED);
                changeStatus(CLOSED);

                var events = getLifecycleEvents();

                assertThat(events).hasSize(7);

                assertThat(events)
                                .extracting(TicketStatusChangedEvent::previousStatus)
                                .containsExactly(
                                                OPEN,
                                                IN_PROGRESS,
                                                PENDING,
                                                IN_PROGRESS,
                                                RESOLVED,
                                                IN_PROGRESS,
                                                RESOLVED);

                assertThat(events)
                                .extracting(TicketStatusChangedEvent::newStatus)
                                .containsExactly(
                                                IN_PROGRESS,
                                                PENDING,
                                                IN_PROGRESS,
                                                RESOLVED,
                                                IN_PROGRESS,
                                                RESOLVED,
                                                CLOSED);

                assertThat(events)
                                .extracting(TicketStatusChangedEvent::statusHistoryId)
                                .doesNotContainNull()
                                .doesNotHaveDuplicates();

                assertThat(events).allSatisfy(event -> {

                        assertThat(event.ticketId())
                                        .isEqualTo(ticketId);

                        assertThat(event.performedByUserId())
                                        .isEqualTo(administrator.getId());

                        assertThat(event.assignedAgentId())
                                        .isNull();
                });

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(7);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(CLOSED);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldNotPublishEventForSameStatusRequest() {

                changeStatus(IN_PROGRESS);

                var eventsBefore = getLifecycleEvents();

                assertThat(eventsBefore).hasSize(1);

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isFalse();

                assertThat(getLifecycleEvents())
                                .containsExactlyElementsOf(eventsBefore);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldNotPublishEventForInvalidTransition() {

                assertThatThrownBy(() -> changeStatus(CLOSED))
                                .isInstanceOf(
                                                TicketLifecycleConflictException.class);

                assertThat(getLifecycleEvents()).isEmpty();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(OPEN);
        }

        @Test
        void shouldNotPublishEventForUnauthorizedRequest() {

                createAndAssignAgent(5);

                User otherAgent = getAgentUser(
                                createAdditionalAgent());

                assertDeniedAndStateUnchanged(
                                otherAgent,
                                IN_PROGRESS);

                assertDeniedAndStateUnchanged(
                                customer,
                                IN_PROGRESS);

                assertThat(getLifecycleEvents()).isEmpty();
        }

        @Test
        void shouldNotPublishEventForReopeningCapacityConflict() {

                Long agentId = createAndAssignAgent(1);

                resolveTicket();

                var eventsBefore = getLifecycleEvents();

                assertThat(eventsBefore).hasSize(2);

                Long anotherTicketId = fixtures.createUnassignedTicket(
                                customer.getId(),
                                "Event capacity verification ticket",
                                TicketCategory.TECHNICAL_SUPPORT);

                ticketAssignmentService.assignManually(
                                anotherTicketId,
                                new AssignTicketRequest(
                                                agentId,
                                                "Consume available capacity"),
                                administrator);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);

                assertThatThrownBy(() -> changeStatus(IN_PROGRESS))
                                .isInstanceOf(
                                                TicketLifecycleConflictException.class)
                                .hasMessageContaining(
                                                "maximum active ticket capacity");

                assertThat(getLifecycleEvents())
                                .containsExactlyElementsOf(eventsBefore);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(RESOLVED);
        }

        @Test
        void shouldNotPublishEventForInvalidRequest() {

                assertThatThrownBy(() -> lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS,
                                                "   "),
                                administrator))
                                .isInstanceOf(IllegalArgumentException.class);

                assertThat(getLifecycleEvents()).isEmpty();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldPublishOneEventForSuccessfulStatusTransition() {

                assertThat(getLifecycleEvents()).isEmpty();

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isTrue();

                var events = getLifecycleEvents();

                assertThat(events).hasSize(1);

                var event = events.getFirst();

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

                assertThat(event.statusHistoryId())
                                .isPositive();
        }

        private TicketStatusUpdateResponse changeStatus(
                        TicketStatus status) {

                return lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                status,
                                                "Lifecycle transition to " + status),
                                administrator);
        }

        private void resolveTicket() {

                changeStatus(IN_PROGRESS);
                changeStatus(RESOLVED);
        }

        private Long createAdditionalAgent() {

                return fixtures.createAgent(
                                "Additional Lifecycle Agent",
                                Set.of(TicketCategory.TECHNICAL_SUPPORT),
                                5,
                                AgentAvailability.AVAILABLE);
        }

        private User getAgentUser(Long agentId) {

                return new TransactionTemplate(transactionManager)
                                .execute(status -> {

                                        var agent = agentProfileRepository
                                                        .findById(agentId)
                                                        .orElseThrow();

                                        return userRepository
                                                        .findById(agent.getUser().getId())
                                                        .orElseThrow();
                                });
        }

        private void assertDeniedAndStateUnchanged(
                        User actor,
                        TicketStatus targetStatus) {

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                Long assignedAgentIdBefore = before.isAssigned()
                                ? before.getAssignedAgent().getId()
                                : null;

                long statusHistoryCount = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                long assignmentHistoryCount = assignmentHistoryRepository
                                .countByTicket_Id(ticketId);

                assertThatThrownBy(() -> lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                targetStatus,
                                                "Authorization verification"),
                                actor))
                                .isInstanceOf(AccessDeniedException.class);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                Long assignedAgentIdAfter = after.isAssigned()
                                ? after.getAssignedAgent().getId()
                                : null;

                assertThat(after.getStatus())
                                .isEqualTo(before.getStatus());

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(assignedAgentIdAfter)
                                .isEqualTo(assignedAgentIdBefore);

                assertThat(after.getAssignedAt())
                                .isEqualTo(before.getAssignedAt());

                assertThat(after.getAssignmentType())
                                .isEqualTo(before.getAssignmentType());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(statusHistoryCount);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(assignmentHistoryCount);
        }

        @Test
        void shouldAllowAdministratorToUpdateAssignedTicket() {

                Long agentId = createAndAssignAgent(5);

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isTrue();

                assertThat(response.status())
                                .isEqualTo(IN_PROGRESS);

                assertThat(response.assignedAgentId())
                                .isEqualTo(agentId);

                var history = lifecycleService.getStatusHistory(
                                ticketId,
                                administrator);

                assertThat(history).hasSize(1);

                assertThat(history.getFirst().performedByUserId())
                                .isEqualTo(administrator.getId());

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldAllowAgentToUpdateOwnAssignedTicket() {

                Long agentId = createAndAssignAgent(5);

                User agent = getAgentUser(agentId);

                var response = lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS,
                                                "Agent started investigation"),
                                agent);

                assertThat(response.changed()).isTrue();

                assertThat(response.previousStatus())
                                .isEqualTo(OPEN);

                assertThat(response.status())
                                .isEqualTo(IN_PROGRESS);

                assertThat(response.assignedAgentId())
                                .isEqualTo(agentId);

                assertThat(ticketRepository.findById(ticketId)
                                .orElseThrow().getStatus())
                                .isEqualTo(IN_PROGRESS);

                var history = lifecycleService.getStatusHistory(
                                ticketId,
                                administrator);

                assertThat(history).hasSize(1);

                assertThat(history.getFirst().performedByUserId())
                                .isEqualTo(agent.getId());

                assertThat(history.getFirst().reason())
                                .isEqualTo("Agent started investigation");

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldRejectAgentUpdatingAnotherAgentsTicket() {

                createAndAssignAgent(5);

                Long otherAgentId = createAdditionalAgent();

                User otherAgent = getAgentUser(otherAgentId);

                assertDeniedAndStateUnchanged(
                                otherAgent,
                                IN_PROGRESS);
        }

        @Test
        void shouldRejectAgentUpdatingUnassignedTicket() {

                Long agentId = createAdditionalAgent();

                User agent = getAgentUser(agentId);

                assertThat(ticketRepository.findById(ticketId)
                                .orElseThrow().isAssigned())
                                .isFalse();

                assertDeniedAndStateUnchanged(
                                agent,
                                IN_PROGRESS);
        }

        @Test
        void shouldAllowAgentSameStatusRequestWithoutChanges() {

                Long agentId = createAndAssignAgent(5);

                User agent = getAgentUser(agentId);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var response = lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                OPEN,
                                                "Duplicate status request"),
                                agent);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(response.changed()).isFalse();

                assertThat(response.status()).isEqualTo(OPEN);

                assertThat(response.assignedAgentId())
                                .isEqualTo(agentId);

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldRejectAssignedAgentStatusHistoryAccess() {

                Long agentId = createAndAssignAgent(5);

                changeStatus(IN_PROGRESS);

                User agent = getAgentUser(agentId);

                assertThatThrownBy(() -> lifecycleService.getStatusHistory(
                                ticketId,
                                agent))
                                .isInstanceOf(AccessDeniedException.class)
                                .hasMessageContaining(
                                                "Only administrators");

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldCountPendingTicketTowardsAgentCapacity() {

                Long agentId = createAndAssignAgent(1);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);

                changeStatus(IN_PROGRESS);
                changeStatus(PENDING);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);

                var agent = agentProfileRepository
                                .findById(agentId)
                                .orElseThrow();

                assertThat(intelligentRoutingService
                                .hasRemainingCapacity(agent))
                                .isFalse();
        }

        @Test
        void shouldReleaseCapacityWhenTicketIsResolved() {

                Long agentId = createAndAssignAgent(1);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);

                resolveTicket();

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isZero();

                var agent = agentProfileRepository
                                .findById(agentId)
                                .orElseThrow();

                assertThat(intelligentRoutingService
                                .hasRemainingCapacity(agent))
                                .isTrue();

                var ticket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(ticket.getStatus())
                                .isEqualTo(RESOLVED);

                assertThat(ticket.isAssigned()).isTrue();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldNotCountClosedTicketTowardsCapacity() {

                Long agentId = createAndAssignAgent(1);

                resolveTicket();
                changeStatus(CLOSED);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isZero();

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(CLOSED);
        }

        @Test
        void shouldRejectActorWithoutPersistentId() {

                User transientActor = new User(
                                "Transient Admin",
                                "transient-admin@example.test",
                                passwordEncoder.encode("TestPassword123!"),
                                Role.ADMIN);

                assertThat(transientActor.getId()).isNull();

                assertDeniedAndStateUnchanged(
                                transientActor,
                                IN_PROGRESS);
        }

        @Test
        void shouldRejectDeletedAuthenticatedActor() {

                Long adminId = fixtures.createAdministrator(
                                "Deleted Lifecycle Admin");

                User staleActor = userRepository
                                .findById(adminId)
                                .orElseThrow();

                userRepository.deleteById(adminId);

                assertThat(userRepository.existsById(adminId))
                                .isFalse();

                assertDeniedAndStateUnchanged(
                                staleActor,
                                IN_PROGRESS);
        }

        @Test
        void shouldRejectPreviousAgentAfterReassignment() {

                Long firstAgentId = createAndAssignAgent(5);

                User previousAgent = getAgentUser(firstAgentId);

                Long secondAgentId = createAdditionalAgent();

                User currentAgent = getAgentUser(secondAgentId);

                ticketAssignmentService.assignManually(
                                ticketId,
                                new AssignTicketRequest(
                                                secondAgentId,
                                                "Reassign for ownership verification"),
                                administrator);

                assertDeniedAndStateUnchanged(
                                previousAgent,
                                IN_PROGRESS);

                var response = lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS,
                                                "Current agent started investigation"),
                                currentAgent);

                assertThat(response.changed()).isTrue();

                assertThat(response.status())
                                .isEqualTo(IN_PROGRESS);

                assertThat(response.assignedAgentId())
                                .isEqualTo(secondAgentId);

                var history = lifecycleService.getStatusHistory(
                                ticketId,
                                administrator);

                assertThat(history).hasSize(1);

                assertThat(history.getFirst().performedByUserId())
                                .isEqualTo(currentAgent.getId());

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);
        }

        @Test
        void shouldRejectPreviousAgentAfterUnassignment() {

                Long agentId = createAndAssignAgent(5);

                User previousAgent = getAgentUser(agentId);

                ticketAssignmentService.unassign(
                                ticketId,
                                new UnassignTicketRequest(
                                                "Unassign for ownership verification"),
                                administrator);

                assertThat(ticketRepository
                                .findById(ticketId)
                                .orElseThrow()
                                .isAssigned())
                                .isFalse();

                assertDeniedAndStateUnchanged(
                                previousAgent,
                                IN_PROGRESS);

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isTrue();

                assertThat(response.assignedAgentId())
                                .isNull();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);
        }

        @Test
        void shouldReopenTicketWhenAgentHasRemainingCapacity() {

                Long agentId = createAndAssignAgent(1);

                resolveTicket();

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isTrue();
                assertThat(response.previousStatus())
                                .isEqualTo(RESOLVED);
                assertThat(response.status())
                                .isEqualTo(IN_PROGRESS);
                assertThat(response.assignedAgentId())
                                .isEqualTo(agentId);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getAssignedAt())
                                .isEqualTo(before.getAssignedAt());

                assertThat(after.getAssignmentType())
                                .isEqualTo(before.getAssignmentType());

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion() + 1);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(3);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);
        }

        @Test
        void shouldRejectReopeningWhenAgentCapacityIsFull() {

                Long agentId = createAndAssignAgent(1);

                resolveTicket();

                Long anotherTicketId = fixtures.createUnassignedTicket(
                                customer.getId(),
                                "Capacity consuming ticket",
                                TicketCategory.TECHNICAL_SUPPORT);

                ticketAssignmentService.assignManually(
                                anotherTicketId,
                                new AssignTicketRequest(
                                                agentId,
                                                "Consume remaining capacity"),
                                administrator);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                long historyCount = statusHistoryRepository
                                .countByTicket_Id(ticketId);

                assertThatThrownBy(() -> changeStatus(IN_PROGRESS))
                                .isInstanceOf(
                                                TicketLifecycleConflictException.class)
                                .hasMessageContaining(
                                                "maximum active ticket capacity");

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(RESOLVED);

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(after.getAssignedAt())
                                .isEqualTo(before.getAssignedAt());

                assertThat(after.getAssignmentType())
                                .isEqualTo(before.getAssignmentType());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(historyCount);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isEqualTo(1);
        }

        @Test
        void shouldRejectReopeningForDisabledAgent() {

                Long agentId = createAndAssignAgent(1);

                resolveTicket();

                TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

                transactionTemplate.executeWithoutResult(status -> {

                        var agent = agentProfileRepository
                                        .findById(agentId)
                                        .orElseThrow();

                        var agentUser = agent.getUser();

                        agentUser.disable();

                        userRepository.saveAndFlush(agentUser);
                });

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThatThrownBy(() -> changeStatus(IN_PROGRESS))
                                .isInstanceOf(
                                                TicketLifecycleConflictException.class)
                                .hasMessageContaining(
                                                "Assigned agent is not eligible for reopening");

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus())
                                .isEqualTo(RESOLVED);

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(after.getAssignedAt())
                                .isEqualTo(before.getAssignedAt());

                assertThat(after.getAssignmentType())
                                .isEqualTo(before.getAssignmentType());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(2);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                assertThat(intelligentRoutingService
                                .countActiveTickets(agentId))
                                .isZero();
        }

        @Test
        void shouldUpdateStatusAndPersistHistory() {

                TicketStatusUpdateResponse response = lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS,
                                                "Started investigation"),
                                administrator);

                assertThat(response.changed()).isTrue();
                assertThat(response.previousStatus()).isEqualTo(OPEN);
                assertThat(response.status()).isEqualTo(IN_PROGRESS);

                assertThat(ticketRepository.findById(ticketId)
                                .orElseThrow().getStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(1);

                var history = lifecycleService.getStatusHistory(
                                ticketId,
                                administrator);

                assertThat(history).hasSize(1);

                assertThat(history.getFirst().previousStatus())
                                .isEqualTo(OPEN);

                assertThat(history.getFirst().newStatus())
                                .isEqualTo(IN_PROGRESS);

                assertThat(history.getFirst().performedByUserId())
                                .isEqualTo(administrator.getId());

                assertThat(history.getFirst().reason())
                                .isEqualTo("Started investigation");
        }

        @Test
        void shouldCompleteLifecycleAndReturnOrderedHistory() {

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS, "Started"),
                                administrator);

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                PENDING, "Waiting for information"),
                                administrator);

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS, "Resumed"),
                                administrator);

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                RESOLVED, "Resolved"),
                                administrator);

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                CLOSED, "Closed"),
                                administrator);

                assertThat(ticketRepository.findById(ticketId)
                                .orElseThrow().getStatus())
                                .isEqualTo(CLOSED);

                var history = lifecycleService.getStatusHistory(
                                ticketId,
                                administrator);

                assertThat(history)
                                .extracting(item -> item.newStatus())
                                .containsExactly(
                                                CLOSED,
                                                RESOLVED,
                                                IN_PROGRESS,
                                                PENDING,
                                                IN_PROGRESS);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldNotCreateHistoryForSameStatusRequest() {

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                var response = lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                OPEN, "Duplicate request"),
                                administrator);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(response.changed()).isFalse();
                assertThat(after.getStatus()).isEqualTo(OPEN);

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        private void disableUser(Long userId) {

                new TransactionTemplate(transactionManager)
                                .executeWithoutResult(status -> {

                                        User user = userRepository
                                                        .findById(userId)
                                                        .orElseThrow();

                                        user.disable();

                                        userRepository.saveAndFlush(user);
                                });
        }

        @Test
        void shouldRejectDisabledAdministrator() {

                assertThat(administrator.isEnabled()).isTrue();

                disableUser(administrator.getId());

                assertThat(administrator.isEnabled()).isTrue();

                assertThat(userRepository
                                .findById(administrator.getId())
                                .orElseThrow()
                                .isEnabled())
                                .isFalse();

                assertDeniedAndStateUnchanged(
                                administrator,
                                IN_PROGRESS);
        }

        @Test
        void shouldRejectDisabledAssignedAgent() {

                Long agentId = createAndAssignAgent(5);

                User agent = getAgentUser(agentId);

                assertThat(agent.isEnabled()).isTrue();

                disableUser(agent.getId());

                assertThat(agent.isEnabled()).isTrue();

                assertThat(userRepository
                                .findById(agent.getId())
                                .orElseThrow()
                                .isEnabled())
                                .isFalse();

                assertDeniedAndStateUnchanged(
                                agent,
                                IN_PROGRESS);
        }

        @Test
        void shouldRejectNullAuthenticatedActor() {

                assertDeniedAndStateUnchanged(
                                null,
                                IN_PROGRESS);
        }

        @Test
        void shouldRejectInvalidTransitionAndPreserveState() {

                var before = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThatThrownBy(() -> lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                CLOSED, "Invalid transition"),
                                administrator))
                                .isInstanceOf(
                                                TicketLifecycleConflictException.class);

                var after = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertThat(after.getStatus()).isEqualTo(OPEN);

                assertThat(after.getVersion())
                                .isEqualTo(before.getVersion());

                assertThat(after.getUpdatedAt())
                                .isEqualTo(before.getUpdatedAt());

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldRejectCustomerStatusUpdate() {

                assertDeniedAndStateUnchanged(
                                customer,
                                IN_PROGRESS);
        }

        @Test
        void shouldRejectUnauthorizedSameStatusRequest() {

                createAndAssignAgent(5);

                Long otherAgentId = createAdditionalAgent();

                User otherAgent = getAgentUser(otherAgentId);

                assertDeniedAndStateUnchanged(
                                otherAgent,
                                OPEN);
        }

        @Test
        void shouldRejectCustomerHistoryAccess() {

                assertThatThrownBy(() -> lifecycleService.getStatusHistory(
                                ticketId,
                                customer))
                                .isInstanceOf(AccessDeniedException.class);
        }

        @Test
        void shouldRejectBlankReason() {

                assertThatThrownBy(() -> lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                IN_PROGRESS, "   "),
                                administrator))
                                .isInstanceOf(IllegalArgumentException.class);

                assertThat(ticketRepository.findById(ticketId)
                                .orElseThrow().getStatus())
                                .isEqualTo(OPEN);

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldAllowAdministratorToReopenUnassignedTicket() {

                resolveTicket();

                var response = changeStatus(IN_PROGRESS);

                assertThat(response.changed()).isTrue();
                assertThat(response.previousStatus())
                                .isEqualTo(RESOLVED);
                assertThat(response.status())
                                .isEqualTo(IN_PROGRESS);
                assertThat(response.assignedAgentId())
                                .isNull();

                assertThat(statusHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isEqualTo(3);

                assertThat(assignmentHistoryRepository
                                .countByTicket_Id(ticketId))
                                .isZero();
        }

        @Test
        void shouldExcludeFullAgentWithPendingTicketFromRouting() {

                Long agentId = createAndAssignAgent(1);

                changeStatus(IN_PROGRESS);
                changeStatus(PENDING);

                var candidates = intelligentRoutingService
                                .rankCandidates(
                                                TicketCategory.TECHNICAL_SUPPORT);

                assertThat(candidates)
                                .extracting(candidate -> candidate.agentId())
                                .doesNotContain(agentId);

                changeStatus(IN_PROGRESS);
                changeStatus(RESOLVED);

                var candidatesAfterResolution = intelligentRoutingService.rankCandidates(
                                TicketCategory.TECHNICAL_SUPPORT);

                assertThat(candidatesAfterResolution)
                                .extracting(candidate -> candidate.agentId())
                                .contains(agentId);
        }
}
