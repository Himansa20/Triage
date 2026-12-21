
package com.example.triage.ticket.messaging.bridge;

import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.shared.messaging.publisher.EventPublishingException;
import com.example.triage.shared.messaging.publisher.RabbitMQEventPublisher;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.TicketAssignmentTestFixtures;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.MessageListenerContainer;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;

import org.springframework.core.env.Environment;
import org.springframework.test.util.ReflectionTestUtils;

import org.aopalliance.aop.Advice;
import com.example.triage.ticket.api.dto.CreateTicketRequest;
import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;

import com.example.triage.ticket.application.TicketService;
import com.example.triage.ticket.application.TicketLifecycleService;

import com.example.triage.ticket.application.event.TicketCreatedEvent;
import com.example.triage.ticket.application.event.TicketCreatedEventListener;
import com.example.triage.ticket.application.event.TicketStatusChangedEvent;

import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.domain.TicketLifecycleConflictException;

import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;

import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import org.mockito.ArgumentCaptor;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationEventPublisher;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.test.context.bean.override.mockito.MockitoBean;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.ticket.messaging.consumer.TicketStatusChangedEventConsumer;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;

@SpringBootTest(properties = {
                "app.messaging.rabbitmq.enabled=true",
                "spring.rabbitmq.host=127.0.0.1",
                "spring.rabbitmq.port=1",
                "spring.rabbitmq.listener.simple.auto-startup=false",
                "spring.rabbitmq.listener.direct.auto-startup=false"
})
class TicketEventBridgeIntegrationTest
                extends PostgreSQLIntegrationTestSupport {

        @Autowired
        private TicketService ticketService;

        @Autowired
        private TicketLifecycleService ticketLifecycleService;

        @Autowired
        private TicketRepository ticketRepository;

        @Autowired
        private TicketStatusHistoryRepository statusHistoryRepository;

        @Autowired
        private TicketAssignmentHistoryRepository assignmentHistoryRepository;

        @Autowired
        private UserRepository userRepository;

        @Autowired
        private AgentProfileRepository agentProfileRepository;

        @Autowired
        private PasswordEncoder passwordEncoder;

        @Autowired
        private PlatformTransactionManager transactionManager;

        @Autowired
        private ApplicationEventPublisher applicationEventPublisher;

        @Autowired
        private ApplicationContext applicationContext;

        @Autowired
        private DataSource dataSource;
        @Autowired
        private TicketStatusChangedEventConsumer lifecycleConsumer;

        @Autowired
        private EventMessageDeserializer eventMessageDeserializer;
        @Autowired
        private Environment environment;
        @Autowired
        private ObjectMapper objectMapper;

        @Autowired
        private RabbitListenerEndpointRegistry listenerRegistry;
        @MockitoBean(enforceOverride = true)
        private RabbitMQEventPublisher eventPublisher;

        private TransactionTemplate transactionTemplate;

        private TicketAssignmentTestFixtures fixtures;

        private Long customerId;

        private User administrator;

        // =========================================
        // Test setup and cleanup
        // =========================================

        @BeforeEach
        void setUp() {

                verifyIsolatedDatabase(dataSource);

                assertFalse(
                                TransactionSynchronizationManager
                                                .isActualTransactionActive());

                transactionTemplate = new TransactionTemplate(transactionManager);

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

                customerId = fixtures.createCustomer(
                                "Transaction Bridge Customer");

                Long administratorId = fixtures.createAdministrator(
                                "Transaction Bridge Administrator");

                administrator = userRepository
                                .findById(administratorId)
                                .orElseThrow();

                User customer = userRepository
                                .findById(customerId)
                                .orElseThrow();

                SecurityContextHolder.clearContext();

                SecurityContextHolder.getContext()
                                .setAuthentication(
                                                new UsernamePasswordAuthenticationToken(
                                                                customer.getEmail(),
                                                                null,
                                                                List.of(
                                                                                new SimpleGrantedAuthority(
                                                                                                "ROLE_CUSTOMER"))));

                reset(eventPublisher);
        }

        @AfterEach
        void tearDown() {

                SecurityContextHolder.clearContext();

                if (fixtures != null) {
                        fixtures.cleanDatabase();
                }
        }

        // =========================================
        // Ticket creation transaction tests
        // =========================================

        // TXB-01
        @Test
        void shouldNotPublishTicketCreatedEventBeforeCommit() {

                Long ticketId = Objects.requireNonNull(
                                transactionTemplate.execute(transaction -> {

                                        Ticket ticket = createTicket();

                                        assertTrue(
                                                        TransactionSynchronizationManager
                                                                        .isActualTransactionActive());

                                        assertNotNull(ticket.getId());

                                        verifyNoInteractions(eventPublisher);

                                        return ticket.getId();
                                }));

                assertTrue(
                                ticketRepository.existsById(ticketId));

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertCreatedEnvelope(envelope, ticketId);
        }

        // TXB-02
        @Test
        void shouldPublishTicketCreatedEventAfterSuccessfulCommit() {

                Ticket ticket = createTicket();

                Long ticketId = ticket.getId();

                assertTrue(
                                ticketRepository.existsById(ticketId));

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertCreatedEnvelope(envelope, ticketId);

                assertNotNull(envelope.eventId());

                assertNotNull(envelope.occurredAt());

                assertEquals(
                                EventEnvelope.CURRENT_SCHEMA_VERSION,
                                envelope.schemaVersion());
        }

        // TXB-03
        @Test
        void shouldNotPublishTicketCreatedEventAfterRollback() {

                Long initialTicketCount = ticketRepository.count();

                Long ticketId = Objects.requireNonNull(
                                transactionTemplate.execute(transaction -> {

                                        Ticket ticket = createTicket();

                                        verifyNoInteractions(eventPublisher);

                                        transaction.setRollbackOnly();

                                        return ticket.getId();
                                }));

                assertFalse(
                                ticketRepository.existsById(ticketId));

                assertEquals(
                                initialTicketCount.longValue(),
                                ticketRepository.count());

                verifyNoInteractions(eventPublisher);
        }

        // TXB-04
        @Test
        void shouldIgnoreTicketCreatedEventWithoutTransaction() {

                Long ticketId = createUnassignedTicket();

                assertFalse(
                                TransactionSynchronizationManager
                                                .isActualTransactionActive());

                applicationEventPublisher.publishEvent(
                                new TicketCreatedEvent(ticketId));

                verifyNoInteractions(eventPublisher);
        }

        // TXB-05
        @Test
        void shouldPreserveCommittedTicketWhenPublishingFails() {

                simulatePublishingFailure();

                Ticket ticket = assertDoesNotThrow(
                                this::createTicket);

                Ticket persistedTicket = ticketRepository
                                .findById(ticket.getId())
                                .orElseThrow();

                assertEquals(
                                TicketStatus.OPEN,
                                persistedTicket.getStatus());

                assertFalse(
                                persistedTicket.isAssigned());

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertCreatedEnvelope(
                                envelope,
                                ticket.getId());
        }

        // =========================================
        // Ticket lifecycle transaction tests
        // =========================================

        // TXB-06
        @Test
        void shouldNotPublishStatusChangedEventBeforeCommit() {

                Long ticketId = createUnassignedTicket();

                transactionTemplate.executeWithoutResult(transaction -> {

                        updateStatus(
                                        ticketId,
                                        TicketStatus.IN_PROGRESS);

                        assertTrue(
                                        TransactionSynchronizationManager
                                                        .isActualTransactionActive());

                        verifyNoInteractions(eventPublisher);
                });

                assertCommittedStatusChange(ticketId);

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertStatusChangedEnvelope(
                                envelope,
                                ticketId);
        }

        // TXB-07
        @Test
        void shouldPublishStatusChangedEventAfterSuccessfulCommit() {

                Long ticketId = createUnassignedTicket();

                updateStatus(
                                ticketId,
                                TicketStatus.IN_PROGRESS);

                assertCommittedStatusChange(ticketId);

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertStatusChangedEnvelope(
                                envelope,
                                ticketId);

                Long historyId = statusHistoryRepository
                                .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                                                ticketId)
                                .orElseThrow()
                                .getId();

                TicketStatusChangedMessage payload = assertInstanceOf(
                                TicketStatusChangedMessage.class,
                                envelope.payload());

                assertEquals(
                                historyId,
                                payload.statusHistoryId());
        }

        // TXB-08
        @Test
        void shouldNotPublishStatusChangedEventAfterRollback() {

                Long ticketId = createUnassignedTicket();

                transactionTemplate.executeWithoutResult(transaction -> {

                        updateStatus(
                                        ticketId,
                                        TicketStatus.IN_PROGRESS);

                        verifyNoInteractions(eventPublisher);

                        transaction.setRollbackOnly();
                });

                assertOriginalTicketState(ticketId);

                verifyNoInteractions(eventPublisher);
        }

        // TXB-09
        @Test
        void shouldIgnoreStatusChangedEventWithoutTransaction() {

                Long ticketId = createUnassignedTicket();

                updateStatus(
                                ticketId,
                                TicketStatus.IN_PROGRESS);

                // Capture the real committed event first.
                EventEnvelope<?> committedEnvelope = capturePublishedEnvelope();

                TicketStatusChangedMessage payload = assertInstanceOf(
                                TicketStatusChangedMessage.class,
                                committedEnvelope.payload());

                clearInvocations(eventPublisher);

                assertFalse(
                                TransactionSynchronizationManager
                                                .isActualTransactionActive());

                // Publish an equivalent internal event outside
                // any active transaction.
                applicationEventPublisher.publishEvent(
                                new TicketStatusChangedEvent(
                                                payload.ticketId(),
                                                payload.ticketNumber(),
                                                payload.previousStatus(),
                                                payload.newStatus(),
                                                payload.performedByUserId(),
                                                payload.assignedAgentId(),
                                                payload.statusHistoryId(),
                                                "Non-transactional test event",
                                                LocalDateTime.now(),
                                                committedEnvelope.occurredAt()));

                verifyNoInteractions(eventPublisher);

                assertCommittedStatusChange(ticketId);
        }

        // TXB-10
        @Test
        void shouldPreserveCommittedStatusAndHistoryWhenPublishingFails() {

                Long ticketId = createUnassignedTicket();

                simulatePublishingFailure();

                assertDoesNotThrow(
                                () -> updateStatus(
                                                ticketId,
                                                TicketStatus.IN_PROGRESS));

                assertCommittedStatusChange(ticketId);

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertStatusChangedEnvelope(
                                envelope,
                                ticketId);
        }

        // =========================================
        // Additional transaction integration tests
        // =========================================

        // TXB-11
        @Test
        void shouldPublishMultipleEventsAfterSuccessfulCommit() {

                Long ticketId = Objects.requireNonNull(
                                transactionTemplate.execute(transaction -> {

                                        Ticket ticket = createTicket();

                                        updateStatus(
                                                        ticket.getId(),
                                                        TicketStatus.IN_PROGRESS);

                                        verifyNoInteractions(eventPublisher);

                                        return ticket.getId();
                                }));

                assertCommittedStatusChange(ticketId);

                ArgumentCaptor<EventEnvelope> captor = ArgumentCaptor.forClass(
                                EventEnvelope.class);

                verify(eventPublisher, times(2))
                                .publish(captor.capture());

                List<EventEnvelope> envelopes = captor.getAllValues();

                EventEnvelope<?> createdEnvelope = envelopes.get(0);

                EventEnvelope<?> statusEnvelope = envelopes.get(1);

                assertCreatedEnvelope(
                                createdEnvelope,
                                ticketId);

                assertStatusChangedEnvelope(
                                statusEnvelope,
                                ticketId);

                assertNotEquals(
                                createdEnvelope.eventId(),
                                statusEnvelope.eventId());

                verifyNoMoreInteractions(eventPublisher);
        }

        // TXB-12
        @Test
        void shouldDiscardMultipleEventsAfterRollback() {

                Long ticketId = Objects.requireNonNull(
                                transactionTemplate.execute(transaction -> {

                                        Ticket ticket = createTicket();

                                        updateStatus(
                                                        ticket.getId(),
                                                        TicketStatus.IN_PROGRESS);

                                        verifyNoInteractions(eventPublisher);

                                        transaction.setRollbackOnly();

                                        return ticket.getId();
                                }));

                assertFalse(
                                ticketRepository.existsById(ticketId));

                assertEquals(
                                0L,
                                statusHistoryRepository
                                                .countByTicket_Id(ticketId));

                verifyNoInteractions(eventPublisher);
        }

        // TXB-13
        @Test
        void shouldDisableLegacyListenerInRabbitMqMode() {

                assertTrue(
                                applicationContext
                                                .getBeansOfType(
                                                                TicketCreatedEventListener.class)
                                                .isEmpty());

                assertEquals(
                                1,
                                applicationContext
                                                .getBeansOfType(
                                                                TicketEventBridge.class)
                                                .size());

                assertTrue(
                                mockingDetails(eventPublisher)
                                                .isMock());

                Ticket ticket = createTicket();

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertCreatedEnvelope(
                                envelope,
                                ticket.getId());

                Ticket persistedTicket = ticketRepository
                                .findById(ticket.getId())
                                .orElseThrow();

                assertFalse(
                                persistedTicket.isAssigned());
        }

        // TXB-14
        @Test
        void shouldNotPublishEventForSameStatusNoOp() {

                Long ticketId = createUnassignedTicket();

                var response = ticketLifecycleService
                                .updateStatus(
                                                ticketId,
                                                new UpdateTicketStatusRequest(
                                                                TicketStatus.OPEN,
                                                                "Same status integration test"),
                                                administrator);

                assertFalse(response.changed());

                assertOriginalTicketState(ticketId);

                verifyNoInteractions(eventPublisher);
        }

        // TXB-15
        @Test
        void shouldNotPublishEventForInvalidStatusTransition() {

                Long ticketId = createUnassignedTicket();

                assertThrows(
                                TicketLifecycleConflictException.class,
                                () -> updateStatus(
                                                ticketId,
                                                TicketStatus.CLOSED));

                assertOriginalTicketState(ticketId);

                verifyNoInteractions(eventPublisher);
        }

        // =========================================
        // Test fixtures and helper methods
        // =========================================

        private Ticket createTicket() {

                return ticketService.createTicket(
                                new CreateTicketRequest(
                                                "Transaction bridge test ticket",
                                                "Integration testing of transaction-aware events",
                                                TicketCategory.TECHNICAL_SUPPORT));
        }

        private Long createUnassignedTicket() {

                return fixtures.createUnassignedTicket(
                                customerId,
                                "Transaction bridge lifecycle fixture",
                                TicketCategory.TECHNICAL_SUPPORT);
        }

        private void updateStatus(
                        Long ticketId,
                        TicketStatus targetStatus) {

                ticketLifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                targetStatus,
                                                "Transaction bridge lifecycle test"),
                                administrator);
        }

        private void simulatePublishingFailure() {

                doThrow(
                                new EventPublishingException(
                                                "Simulated post-commit publishing failure"))
                                .when(eventPublisher)
                                .publish(any(EventEnvelope.class));
        }

        private EventEnvelope<?> capturePublishedEnvelope() {

                ArgumentCaptor<EventEnvelope> captor = ArgumentCaptor.forClass(
                                EventEnvelope.class);

                verify(eventPublisher, times(1))
                                .publish(captor.capture());

                verifyNoMoreInteractions(eventPublisher);

                return captor.getValue();
        }

        private void assertCreatedEnvelope(
                        EventEnvelope<?> envelope,
                        Long ticketId) {

                assertEquals(
                                EventType.TICKET_CREATED,
                                envelope.eventType());

                TicketCreatedMessage payload = assertInstanceOf(
                                TicketCreatedMessage.class,
                                envelope.payload());

                assertEquals(
                                ticketId,
                                payload.ticketId());
        }

        private void assertStatusChangedEnvelope(
                        EventEnvelope<?> envelope,
                        Long ticketId) {

                assertEquals(
                                EventType.TICKET_STATUS_CHANGED,
                                envelope.eventType());

                TicketStatusChangedMessage payload = assertInstanceOf(
                                TicketStatusChangedMessage.class,
                                envelope.payload());

                assertAll(
                                () -> assertEquals(
                                                ticketId,
                                                payload.ticketId()),

                                () -> assertEquals(
                                                TicketStatus.OPEN,
                                                payload.previousStatus()),

                                () -> assertEquals(
                                                TicketStatus.IN_PROGRESS,
                                                payload.newStatus()),

                                () -> assertEquals(
                                                administrator.getId(),
                                                payload.performedByUserId()),

                                () -> assertNull(
                                                payload.assignedAgentId()),

                                () -> assertNotNull(
                                                payload.statusHistoryId()));
        }

        private void assertCommittedStatusChange(
                        Long ticketId) {

                Ticket persistedTicket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertEquals(
                                TicketStatus.IN_PROGRESS,
                                persistedTicket.getStatus());

                assertEquals(
                                1L,
                                statusHistoryRepository
                                                .countByTicket_Id(ticketId));
        }

        private void assertOriginalTicketState(
                        Long ticketId) {

                Ticket persistedTicket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                assertEquals(
                                TicketStatus.OPEN,
                                persistedTicket.getStatus());

                assertEquals(
                                0L,
                                statusHistoryRepository
                                                .countByTicket_Id(ticketId));
        }

        // =========================================
        // Lifecycle consumer integration tests
        // =========================================

        // TXB-16
        @Test
        void shouldRegisterRealLifecycleConsumerWithoutStartingBrokerListener() {

                verifyIsolatedDatabase(dataSource);

                assertFalse(
                                mockingDetails(lifecycleConsumer).isMock());

                assertFalse(
                                mockingDetails(eventMessageDeserializer).isMock());

                assertEquals(
                                1,
                                applicationContext.getBeansOfType(
                                                TicketStatusChangedEventConsumer.class)
                                                .size());

                assertTrue(
                                applicationContext.getBeansOfType(
                                                TicketCreatedEventListener.class)
                                                .isEmpty());

                var lifecycleListener = listenerRegistry.getListenerContainer(
                                "ticketStatusChangedEventConsumer");

                var assignmentListener = listenerRegistry.getListenerContainer(
                                "ticketCreatedEventConsumer");

                assertEffectiveListenerConfiguration(lifecycleListener);

                assertEffectiveListenerConfiguration(assignmentListener);

                assertEffectiveMessagingProperties();

                assertTrue(
                                mockingDetails(eventPublisher).isMock());
        }

        private void assertEffectiveListenerConfiguration(
                        MessageListenerContainer listenerContainer) {

                assertNotNull(listenerContainer);

                SimpleMessageListenerContainer container = assertInstanceOf(
                                SimpleMessageListenerContainer.class,
                                listenerContainer);

                assertFalse(container.isRunning());

                assertFalse(container.isAutoStartup());

                assertEquals(
                                AcknowledgeMode.AUTO,
                                container.getAcknowledgeMode());

                Boolean defaultRequeueRejected = ReflectionTestUtils.invokeMethod(
                                container,
                                "isDefaultRequeueRejected");

                assertEquals(
                                Boolean.FALSE,
                                defaultRequeueRejected);

                Integer prefetchCount = ReflectionTestUtils.invokeMethod(
                                container,
                                "getPrefetchCount");

                assertEquals(
                                Integer.valueOf(1),
                                prefetchCount);

                Advice[] adviceChain = ReflectionTestUtils.invokeMethod(
                                container,
                                "getAdviceChain");

                assertTrue(
                                adviceChain == null || adviceChain.length == 0,
                                "Listener must not have configured retry advice");
        }

        // TXB-17
        @Test
        void shouldProcessCommittedLifecycleEventWithoutDatabaseChanges() {

                Long ticketId = createUnassignedTicket();

                updateStatus(
                                ticketId,
                                TicketStatus.IN_PROGRESS);

                assertCommittedStatusChange(ticketId);

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                assertStatusChangedEnvelope(
                                envelope,
                                ticketId);

                LifecycleSnapshot beforeProcessing = captureLifecycleSnapshot(ticketId);

                Message incomingMessage = lifecycleMessage(envelope);

                assertDoesNotThrow(() -> lifecycleConsumer.handleTicketStatusChanged(
                                incomingMessage));

                assertEquals(
                                beforeProcessing,
                                captureLifecycleSnapshot(ticketId));

                assertCommittedStatusChange(ticketId);

                verifyNoMoreInteractions(eventPublisher);
        }

        // TXB-18
        @Test
        void shouldPreserveDatabaseStateOnRepeatedLifecycleEventDelivery() {

                Long ticketId = createUnassignedTicket();

                updateStatus(
                                ticketId,
                                TicketStatus.IN_PROGRESS);

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                Message duplicateMessage = lifecycleMessage(envelope);

                LifecycleSnapshot original = captureLifecycleSnapshot(ticketId);

                assertDoesNotThrow(() -> lifecycleConsumer.handleTicketStatusChanged(
                                duplicateMessage));

                assertEquals(
                                original,
                                captureLifecycleSnapshot(ticketId));

                assertDoesNotThrow(() -> lifecycleConsumer.handleTicketStatusChanged(
                                duplicateMessage));

                assertEquals(
                                original,
                                captureLifecycleSnapshot(ticketId));

                assertCommittedStatusChange(ticketId);

                verifyNoMoreInteractions(eventPublisher);
        }

        // TXB-19
        @Test
        void shouldProcessHistoricalLifecycleEventWithoutRevertingCurrentStatus() {

                Long ticketId = createUnassignedTicket();

                updateStatus(
                                ticketId,
                                TicketStatus.IN_PROGRESS);

                EventEnvelope<?> historicalEnvelope = capturePublishedEnvelope();

                assertStatusChangedEnvelope(
                                historicalEnvelope,
                                ticketId);

                clearInvocations(eventPublisher);

                updateStatus(
                                ticketId,
                                TicketStatus.RESOLVED);

                EventEnvelope<?> latestEnvelope = capturePublishedEnvelope();

                TicketStatusChangedMessage latestPayload = assertInstanceOf(
                                TicketStatusChangedMessage.class,
                                latestEnvelope.payload());

                assertEquals(
                                TicketStatus.IN_PROGRESS,
                                latestPayload.previousStatus());

                assertEquals(
                                TicketStatus.RESOLVED,
                                latestPayload.newStatus());

                assertNotEquals(
                                historicalEnvelope.eventId(),
                                latestEnvelope.eventId());

                LifecycleSnapshot latestState = captureLifecycleSnapshot(ticketId);

                assertEquals(
                                TicketStatus.RESOLVED,
                                latestState.ticketStatus());

                assertEquals(
                                2L,
                                latestState.statusHistoryCount());

                assertDoesNotThrow(() -> lifecycleConsumer.handleTicketStatusChanged(
                                lifecycleMessage(historicalEnvelope)));

                assertEquals(
                                latestState,
                                captureLifecycleSnapshot(ticketId));

                verifyNoMoreInteractions(eventPublisher);
        }

        // TXB-20
        @Test
        void shouldRejectInvalidLifecycleMessageWithoutDatabaseChanges() {

                Long ticketId = createUnassignedTicket();

                updateStatus(
                                ticketId,
                                TicketStatus.IN_PROGRESS);

                EventEnvelope<?> envelope = capturePublishedEnvelope();

                LifecycleSnapshot original = captureLifecycleSnapshot(ticketId);

                String validJson = objectMapper.writeValueAsString(envelope);

                String invalidJson = validJson.replace(
                                "\"schemaVersion\":1",
                                "\"schemaVersion\":2");

                assertNotEquals(
                                validJson,
                                invalidJson);

                assertThrows(
                                AmqpRejectAndDontRequeueException.class,
                                () -> lifecycleConsumer.handleTicketStatusChanged(
                                                lifecycleMessage(invalidJson)));

                assertEquals(
                                original,
                                captureLifecycleSnapshot(ticketId));

                assertCommittedStatusChange(ticketId);

                verifyNoMoreInteractions(eventPublisher);
        }

        // =========================================
        // Lifecycle consumer message helpers
        // =========================================

        private Message lifecycleMessage(
                        EventEnvelope<?> envelope) {

                return lifecycleMessage(
                                objectMapper.writeValueAsString(envelope));
        }

        private Message lifecycleMessage(String json) {

                MessageProperties properties = new MessageProperties();

                properties.setContentType(
                                MessageProperties.CONTENT_TYPE_JSON);

                properties.setContentEncoding("UTF-8");

                return new Message(
                                json.getBytes(StandardCharsets.UTF_8),
                                properties);
        }

        // =========================================
        // Lifecycle database snapshot
        // =========================================

        private LifecycleSnapshot captureLifecycleSnapshot(
                        Long ticketId) {

                return Objects.requireNonNull(
                                transactionTemplate.execute(transaction -> {

                                        Ticket ticket = ticketRepository
                                                        .findById(ticketId)
                                                        .orElseThrow();

                                        Long latestHistoryId = statusHistoryRepository
                                                        .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                                                                        ticketId)
                                                        .map(history -> history.getId())
                                                        .orElse(null);

                                        Long assignedAgentId = ticket.getAssignedAgent() == null
                                                        ? null
                                                        : ticket.getAssignedAgent().getId();

                                        return new LifecycleSnapshot(
                                                        ticket.getStatus(),
                                                        ticket.getUpdatedAt(),
                                                        assignedAgentId,
                                                        ticket.getAssignedAt(),
                                                        latestHistoryId,
                                                        statusHistoryRepository.countByTicket_Id(
                                                                        ticketId),
                                                        assignmentHistoryRepository.countByTicket_Id(
                                                                        ticketId),
                                                        ticketRepository.count(),
                                                        statusHistoryRepository.count(),
                                                        assignmentHistoryRepository.count());
                                }));
        }

        private record LifecycleSnapshot(
                        TicketStatus ticketStatus,
                        LocalDateTime updatedAt,
                        Long assignedAgentId,
                        LocalDateTime assignedAt,
                        Long latestStatusHistoryId,
                        long statusHistoryCount,
                        long assignmentHistoryCount,
                        long totalTicketCount,
                        long totalStatusHistoryCount,
                        long totalAssignmentHistoryCount) {
        }

        private void assertEffectiveMessagingProperties() {

                String prefix = "spring.rabbitmq.listener.simple.";

                assertAll(
                                () -> assertEquals(
                                                "simple",
                                                environment.getProperty(
                                                                "spring.rabbitmq.listener.type")),

                                () -> assertEquals(
                                                Integer.valueOf(1),
                                                environment.getProperty(
                                                                prefix + "concurrency",
                                                                Integer.class)),

                                () -> assertEquals(
                                                Integer.valueOf(1),
                                                environment.getProperty(
                                                                prefix + "max-concurrency",
                                                                Integer.class)),

                                () -> assertEquals(
                                                Boolean.FALSE,
                                                environment.getProperty(
                                                                prefix + "retry.enabled",
                                                                Boolean.class)),

                                () -> assertEquals(
                                                Boolean.FALSE,
                                                environment.getProperty(
                                                                "spring.rabbitmq.template.retry.enabled",
                                                                Boolean.class)),

                                () -> assertEquals(
                                                Boolean.FALSE,
                                                environment.getProperty(
                                                                prefix + "auto-startup",
                                                                Boolean.class)),

                                () -> assertEquals(
                                                Boolean.TRUE,
                                                environment.getProperty(
                                                                "app.messaging.rabbitmq.enabled",
                                                                Boolean.class)));
        }
}
