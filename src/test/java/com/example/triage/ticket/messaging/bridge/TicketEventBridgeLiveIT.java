
package com.example.triage.ticket.messaging.bridge;

import com.example.triage.agent.infrastructure.AgentProfileRepository;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.shared.messaging.config.RabbitMQConstants;
import com.example.triage.shared.messaging.publisher.RabbitMQEventPublisher;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.TicketAssignmentTestFixtures;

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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationEventPublisher;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mockingDetails;

@SpringBootTest(properties = {
        "spring.rabbitmq.host=127.0.0.1",
        "spring.rabbitmq.port=5672",
        "spring.rabbitmq.username=guest",
        "spring.rabbitmq.password=guest",
        "spring.rabbitmq.virtual-host=triage_event_flow_verify",
        "spring.rabbitmq.connection-timeout=5s",
        "spring.rabbitmq.publisher-confirm-type=correlated",
        "spring.rabbitmq.publisher-returns=true",
        "spring.rabbitmq.template.mandatory=true",
        "spring.rabbitmq.template.retry.enabled=false",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.rabbitmq.listener.direct.auto-startup=false",
        "app.messaging.rabbitmq.enabled=true",
        "app.messaging.rabbitmq.publisher-confirm-timeout=5s"
})
class TicketEventBridgeLiveIT
        extends PostgreSQLIntegrationTestSupport {

    private static final String VERIFICATION_VHOST = "triage_event_flow_verify";

    private static final String ASSIGNMENT_QUEUE = RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE;

    private static final String LIFECYCLE_QUEUE = RabbitMQConstants.TICKET_LIFECYCLE_QUEUE;

    private static final String ASSIGNMENT_DLQ = RabbitMQConstants.TICKET_ASSIGNMENT_DLQ;

    private static final String LIFECYCLE_DLQ = RabbitMQConstants.TICKET_LIFECYCLE_DLQ;

    private static final long RECEIVE_TIMEOUT = 5000L;

    private static final long EMPTY_QUEUE_TIMEOUT = 300L;

    private static final String STATUS_REASON = "Live transaction event verification";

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
    private RabbitMQEventPublisher eventPublisher;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private ConnectionFactory connectionFactory;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    @Qualifier("ticketAssignmentBinding")
    private Binding assignmentBinding;

    @Autowired
    @Qualifier("ticketLifecycleBinding")
    private Binding lifecycleBinding;

    private TransactionTemplate transactionTemplate;

    private TicketAssignmentTestFixtures fixtures;

    private Long customerId;

    private User administrator;

    // =========================================
    // Setup and cleanup
    // =========================================

    @BeforeEach
    void setUp() {

        verifyIsolatedDatabase(dataSource);

        verifyIsolatedVirtualHost();

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive());

        verifyTopology();

        restoreMainBindings();

        cleanVerificationQueues();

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
                "Live Event Flow Customer");

        Long administratorId = fixtures.createAdministrator(
                "Live Event Flow Administrator");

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
    }

    @AfterEach
    void tearDown() {

        SecurityContextHolder.clearContext();

        try {

            verifyIsolatedVirtualHost();

            restoreMainBindings();

            cleanVerificationQueues();

        } finally {

            if (fixtures != null) {
                fixtures.cleanDatabase();
            }
        }
    }

    // =========================================
    // LIVE-TX-01
    // Environment isolation
    // =========================================

    @Test
    void shouldUseIsolatedDatabaseAndRabbitMqVirtualHost() {

        verifyIsolatedDatabase(dataSource);

        verifyIsolatedVirtualHost();

        verifyTopology();

        assertFalse(
                mockingDetails(eventPublisher).isMock());

        assertEquals(
                1,
                applicationContext
                        .getBeansOfType(
                                TicketEventBridge.class)
                        .size());

        assertTrue(
                applicationContext
                        .getBeansOfType(
                                TicketCreatedEventListener.class)
                        .isEmpty());

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-02
    // Actual creation event delivery
    // =========================================

    @Test
    void shouldDeliverCreatedEventToAssignmentQueue() {

        Ticket ticket = createTicket();

        assertTrue(
                ticketRepository.existsById(ticket.getId()));

        Message message = receiveRequiredMessage(ASSIGNMENT_QUEUE);

        assertCreatedMessage(
                message,
                ticket.getId());

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-03
    // Actual lifecycle event delivery
    // =========================================

    @Test
    void shouldDeliverStatusChangedEventToLifecycleQueue() {

        Long ticketId = createUnassignedTicket();

        updateStatus(
                ticketId,
                TicketStatus.IN_PROGRESS);

        assertCommittedStatusChange(ticketId);

        Message message = receiveRequiredMessage(LIFECYCLE_QUEUE);

        assertStatusChangedMessage(
                message,
                ticketId);

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-04
    // No creation message before commit
    // =========================================

    @Test
    void shouldNotDeliverCreatedMessageBeforeCommit() {

        Long ticketId = Objects.requireNonNull(
                transactionTemplate.execute(transaction -> {

                    Ticket ticket = createTicket();

                    assertTrue(
                            TransactionSynchronizationManager
                                    .isActualTransactionActive());

                    assertAllQueuesEmpty();

                    return ticket.getId();
                }));

        assertTrue(
                ticketRepository.existsById(ticketId));

        assertCreatedMessage(
                receiveRequiredMessage(ASSIGNMENT_QUEUE),
                ticketId);

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-05
    // No lifecycle message before commit
    // =========================================

    @Test
    void shouldNotDeliverLifecycleMessageBeforeCommit() {

        Long ticketId = createUnassignedTicket();

        transactionTemplate.executeWithoutResult(transaction -> {

            updateStatus(
                    ticketId,
                    TicketStatus.IN_PROGRESS);

            assertTrue(
                    TransactionSynchronizationManager
                            .isActualTransactionActive());

            assertAllQueuesEmpty();
        });

        assertCommittedStatusChange(ticketId);

        assertStatusChangedMessage(
                receiveRequiredMessage(LIFECYCLE_QUEUE),
                ticketId);

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-06
    // Creation rollback
    // =========================================

    @Test
    void shouldNotDeliverCreatedMessageAfterRollback() {

        Long ticketId = Objects.requireNonNull(
                transactionTemplate.execute(transaction -> {

                    Ticket ticket = createTicket();

                    assertAllQueuesEmpty();

                    transaction.setRollbackOnly();

                    return ticket.getId();
                }));

        assertFalse(
                ticketRepository.existsById(ticketId));

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-07
    // Lifecycle rollback
    // =========================================

    @Test
    void shouldNotDeliverLifecycleMessageAfterRollback() {

        Long ticketId = createUnassignedTicket();

        transactionTemplate.executeWithoutResult(transaction -> {

            updateStatus(
                    ticketId,
                    TicketStatus.IN_PROGRESS);

            assertAllQueuesEmpty();

            transaction.setRollbackOnly();
        });

        assertOriginalTicketState(ticketId);

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-08
    // No transaction
    // =========================================

    @Test
    void shouldIgnoreEventsPublishedWithoutTransaction() {

        Long ticketId = createUnassignedTicket();

        updateStatus(
                ticketId,
                TicketStatus.IN_PROGRESS);

        Message committedMessage = receiveRequiredMessage(LIFECYCLE_QUEUE);

        assertStatusChangedMessage(
                committedMessage,
                ticketId);

        JsonNode root = objectMapper.readTree(
                committedMessage.getBody());

        JsonNode payload = root.get("payload");

        assertAllQueuesEmpty();

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive());

        applicationEventPublisher.publishEvent(
                new TicketCreatedEvent(ticketId));

        applicationEventPublisher.publishEvent(
                new TicketStatusChangedEvent(
                        ticketId,
                        payload.get("ticketNumber").asText(),
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        administrator.getId(),
                        null,
                        payload.get("statusHistoryId").asLong(),
                        STATUS_REASON,
                        LocalDateTime.now(),
                        Instant.parse(
                                root.get("occurredAt").asText())));

        assertAllQueuesEmpty();

        assertCommittedStatusChange(ticketId);
    }

    // =========================================
    // LIVE-TX-09
    // Multiple committed events
    // =========================================

    @Test
    void shouldDeliverMultipleCommittedEventsToCorrectQueues() {

        Long ticketId = Objects.requireNonNull(
                transactionTemplate.execute(transaction -> {

                    Ticket ticket = createTicket();

                    updateStatus(
                            ticket.getId(),
                            TicketStatus.IN_PROGRESS);

                    assertAllQueuesEmpty();

                    return ticket.getId();
                }));

        assertCommittedStatusChange(ticketId);

        Message createdMessage = receiveRequiredMessage(ASSIGNMENT_QUEUE);

        Message lifecycleMessage = receiveRequiredMessage(LIFECYCLE_QUEUE);

        assertCreatedMessage(
                createdMessage,
                ticketId);

        assertStatusChangedMessage(
                lifecycleMessage,
                ticketId);

        assertNotEquals(
                createdMessage.getMessageProperties()
                        .getMessageId(),
                lifecycleMessage.getMessageProperties()
                        .getMessageId());

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-10
    // Multiple rolled-back events
    // =========================================

    @Test
    void shouldDiscardMultipleEventsAfterRollback() {

        Long ticketId = Objects.requireNonNull(
                transactionTemplate.execute(transaction -> {

                    Ticket ticket = createTicket();

                    updateStatus(
                            ticket.getId(),
                            TicketStatus.IN_PROGRESS);

                    assertAllQueuesEmpty();

                    transaction.setRollbackOnly();

                    return ticket.getId();
                }));

        assertFalse(
                ticketRepository.existsById(ticketId));

        assertEquals(
                0L,
                statusHistoryRepository
                        .countByTicket_Id(ticketId));

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-11
    // JSON contract and AMQP metadata
    // =========================================

    @Test
    void shouldPreserveEventContractsAndAmqpMetadata() {

        Ticket ticket = createTicket();

        Long ticketId = ticket.getId();

        Message createdMessage = receiveRequiredMessage(ASSIGNMENT_QUEUE);

        assertCreatedMessage(
                createdMessage,
                ticketId);

        updateStatus(
                ticketId,
                TicketStatus.IN_PROGRESS);

        Message lifecycleMessage = receiveRequiredMessage(LIFECYCLE_QUEUE);

        assertStatusChangedMessage(
                lifecycleMessage,
                ticketId);

        JsonNode createdRoot = objectMapper.readTree(
                createdMessage.getBody());

        JsonNode lifecycleRoot = objectMapper.readTree(
                lifecycleMessage.getBody());

        assertEquals(5, createdRoot.size());

        assertEquals(5, lifecycleRoot.size());

        assertEquals(
                1,
                createdRoot.get("payload").size());

        assertEquals(
                7,
                lifecycleRoot.get("payload").size());

        assertFalse(
                lifecycleRoot.has("reason"));

        assertFalse(
                lifecycleRoot.get("payload").has("reason"));

        assertFalse(
                lifecycleRoot.toString().contains(STATUS_REASON));

        assertTrue(
                lifecycleRoot.get("payload")
                        .get("assignedAgentId")
                        .isNull());

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-12
    // Unroutable creation event
    // =========================================

    @Test
    void shouldPreserveCommittedTicketWhenCreationEventIsUnroutable() {

        verifyIsolatedVirtualHost();

        try {

            amqpAdmin.removeBinding(assignmentBinding);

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

            assertAllQueuesEmpty();

        } finally {

            amqpAdmin.declareBinding(assignmentBinding);
        }

        // A new event must be delivered after restoration.
        Ticket recoveryTicket = createTicket();

        assertCreatedMessage(
                receiveRequiredMessage(ASSIGNMENT_QUEUE),
                recoveryTicket.getId());

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-13
    // Unroutable lifecycle event
    // =========================================

    @Test
    void shouldPreserveCommittedLifecycleChangeWhenEventIsUnroutable() {

        Long ticketId = createUnassignedTicket();

        verifyIsolatedVirtualHost();

        try {

            amqpAdmin.removeBinding(lifecycleBinding);

            assertDoesNotThrow(
                    () -> updateStatus(
                            ticketId,
                            TicketStatus.IN_PROGRESS));

            assertCommittedStatusChange(ticketId);

            assertAllQueuesEmpty();

        } finally {

            amqpAdmin.declareBinding(lifecycleBinding);
        }

        // Verify that the restored route works.
        Long recoveryTicketId = createUnassignedTicket();

        updateStatus(
                recoveryTicketId,
                TicketStatus.IN_PROGRESS);

        assertCommittedStatusChange(recoveryTicketId);

        assertStatusChangedMessage(
                receiveRequiredMessage(LIFECYCLE_QUEUE),
                recoveryTicketId);

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-14
    // Same-status no-op
    // =========================================

    @Test
    void shouldNotDeliverEventForSameStatusNoOp() {

        Long ticketId = createUnassignedTicket();

        var response = ticketLifecycleService.updateStatus(
                ticketId,
                new UpdateTicketStatusRequest(
                        TicketStatus.OPEN,
                        STATUS_REASON),
                administrator);

        assertFalse(response.changed());

        assertOriginalTicketState(ticketId);

        assertAllQueuesEmpty();
    }

    // =========================================
    // LIVE-TX-15
    // Invalid transition
    // =========================================

    @Test
    void shouldNotDeliverEventForInvalidTransition() {

        Long ticketId = createUnassignedTicket();

        assertThrows(
                TicketLifecycleConflictException.class,
                () -> updateStatus(
                        ticketId,
                        TicketStatus.CLOSED));

        assertOriginalTicketState(ticketId);

        assertAllQueuesEmpty();
    }

    // =========================================
    // Isolation and topology helpers
    // =========================================

    private void verifyIsolatedVirtualHost() {

        assertEquals(
                VERIFICATION_VHOST,
                connectionFactory.getVirtualHost(),
                "Live tests must use the isolated verification vhost");
    }

    private void verifyTopology() {

        verifyIsolatedVirtualHost();

        for (String queue : List.of(
                ASSIGNMENT_QUEUE,
                LIFECYCLE_QUEUE,
                ASSIGNMENT_DLQ,
                LIFECYCLE_DLQ)) {

            assertNotNull(
                    amqpAdmin.getQueueProperties(queue),
                    "Expected queue: " + queue);
        }
    }

    private void restoreMainBindings() {

        verifyIsolatedVirtualHost();

        amqpAdmin.declareBinding(assignmentBinding);

        amqpAdmin.declareBinding(lifecycleBinding);
    }

    private void cleanVerificationQueues() {

        verifyIsolatedVirtualHost();

        for (String queue : List.of(
                ASSIGNMENT_QUEUE,
                LIFECYCLE_QUEUE,
                ASSIGNMENT_DLQ,
                LIFECYCLE_DLQ)) {

            amqpAdmin.purgeQueue(queue, false);
        }
    }

    // =========================================
    // Message receiving helpers
    // =========================================

    private Message receiveRequiredMessage(String queue) {

        verifyIsolatedVirtualHost();

        Message message = rabbitTemplate.receive(
                queue,
                RECEIVE_TIMEOUT);

        assertNotNull(
                message,
                "Expected message in queue: " + queue);

        return message;
    }

    private void assertAllQueuesEmpty() {

        verifyIsolatedVirtualHost();

        for (String queue : List.of(
                ASSIGNMENT_QUEUE,
                LIFECYCLE_QUEUE,
                ASSIGNMENT_DLQ,
                LIFECYCLE_DLQ)) {

            assertNull(
                    rabbitTemplate.receive(
                            queue,
                            EMPTY_QUEUE_TIMEOUT),
                    "Unexpected message in queue: " + queue);
        }
    }

    // =========================================
    // Message contract assertions
    // =========================================

    private JsonNode assertEnvelope(
            Message message,
            String expectedType,
            String expectedRoutingKey) {

        JsonNode root = objectMapper.readTree(message.getBody());

        MessageProperties properties = message.getMessageProperties();

        assertEquals(5, root.size());

        assertEquals(
                expectedType,
                root.get("eventType").asText());

        assertEquals(
                1,
                root.get("schemaVersion").asInt());

        String eventId = root.get("eventId").asText();

        assertEquals(
                4,
                UUID.fromString(eventId).version());

        assertTrue(
                root.get("occurredAt").isString());

        assertDoesNotThrow(() -> {
            Instant.parse(
                    root.get("occurredAt").asText());
        });

        assertEquals(
                eventId,
                properties.getMessageId());

        assertEquals(
                expectedType,
                properties.getType());

        assertEquals(
                "application/json",
                properties.getContentType());

        assertEquals(
                "UTF-8",
                properties.getContentEncoding());

        assertEquals(
                MessageDeliveryMode.PERSISTENT,
                properties.getReceivedDeliveryMode());

        assertEquals(
                Integer.valueOf(1),
                properties.getHeaders().get("schemaVersion"));

        assertEquals(
                RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                properties.getReceivedExchange());

        assertEquals(
                expectedRoutingKey,
                properties.getReceivedRoutingKey());

        assertNotNull(root.get("payload"));

        return root.get("payload");
    }

    private void assertCreatedMessage(
            Message message,
            Long ticketId) {

        JsonNode payload = assertEnvelope(
                message,
                "TICKET_CREATED",
                RabbitMQConstants.TICKET_CREATED_ROUTING_KEY);

        assertEquals(
                1,
                payload.size());

        assertEquals(
                ticketId.longValue(),
                payload.get("ticketId").asLong());
    }

    private void assertStatusChangedMessage(
            Message message,
            Long ticketId) {

        JsonNode payload = assertEnvelope(
                message,
                "TICKET_STATUS_CHANGED",
                RabbitMQConstants.TICKET_STATUS_CHANGED_ROUTING_KEY);

        Ticket ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        Long historyId = statusHistoryRepository
                .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                        ticketId)
                .orElseThrow()
                .getId();

        assertEquals(7, payload.size());

        assertEquals(
                ticketId.longValue(),
                payload.get("ticketId").asLong());

        assertEquals(
                ticket.getTicketNumber(),
                payload.get("ticketNumber").asText());

        assertEquals(
                "OPEN",
                payload.get("previousStatus").asText());

        assertEquals(
                "IN_PROGRESS",
                payload.get("newStatus").asText());

        assertEquals(
                administrator.getId().longValue(),
                payload.get("performedByUserId").asLong());

        assertTrue(
                payload.get("assignedAgentId").isNull());

        assertEquals(
                historyId.longValue(),
                payload.get("statusHistoryId").asLong());

        assertFalse(payload.has("reason"));

        assertFalse(payload.has("occurredAt"));
    }

    // =========================================
    // Database and business operation helpers
    // =========================================

    private Ticket createTicket() {

        return ticketService.createTicket(
                new CreateTicketRequest(
                        "Live event flow test ticket",
                        "Actual RabbitMQ transaction integration test",
                        TicketCategory.TECHNICAL_SUPPORT));
    }

    private Long createUnassignedTicket() {

        return fixtures.createUnassignedTicket(
                customerId,
                "Live lifecycle fixture",
                TicketCategory.TECHNICAL_SUPPORT);
    }

    private void updateStatus(
            Long ticketId,
            TicketStatus targetStatus) {

        ticketLifecycleService.updateStatus(
                ticketId,
                new UpdateTicketStatusRequest(
                        targetStatus,
                        STATUS_REASON),
                administrator);
    }

    private void assertCommittedStatusChange(
            Long ticketId) {

        Ticket ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertEquals(
                TicketStatus.IN_PROGRESS,
                ticket.getStatus());

        assertEquals(
                1L,
                statusHistoryRepository
                        .countByTicket_Id(ticketId));
    }

    private void assertOriginalTicketState(
            Long ticketId) {

        Ticket ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertEquals(
                TicketStatus.OPEN,
                ticket.getStatus());

        assertEquals(
                0L,
                statusHistoryRepository
                        .countByTicket_Id(ticketId));
    }
}
