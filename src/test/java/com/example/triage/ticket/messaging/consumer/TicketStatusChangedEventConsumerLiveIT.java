
package com.example.triage.ticket.messaging.consumer;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.infrastructure.AgentProfileRepository;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.shared.messaging.config.RabbitMQConstants;
import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.shared.messaging.publisher.RabbitMQEventPublisher;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.TicketAssignmentTestFixtures;

import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;
import com.example.triage.ticket.application.TicketLifecycleService;
import com.example.triage.ticket.application.TicketAssignmentService;
import com.example.triage.ticket.application.event.TicketCreatedEventListener;

import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;

import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;

import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageListenerContainer;

import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ApplicationContext;

import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import static org.mockito.Mockito.clearInvocations;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mockingDetails;

@ExtendWith(OutputCaptureExtension.class)
@SpringBootTest(properties = {
                "spring.rabbitmq.host=127.0.0.1",
                "spring.rabbitmq.port=5672",
                "spring.rabbitmq.username=guest",
                "spring.rabbitmq.password=guest",
                "spring.rabbitmq.virtual-host=triage_failure_verify",
                "spring.rabbitmq.connection-timeout=5s",
                "spring.rabbitmq.publisher-confirm-type=correlated",
                "spring.rabbitmq.publisher-returns=true",
                "spring.rabbitmq.template.mandatory=true",
                "spring.rabbitmq.template.retry.enabled=false",
                "spring.rabbitmq.listener.type=simple",
                "spring.rabbitmq.listener.simple.auto-startup=false",
                "spring.rabbitmq.listener.direct.auto-startup=false",
                "spring.rabbitmq.listener.simple.acknowledge-mode=auto",
                "spring.rabbitmq.listener.simple.default-requeue-rejected=false",
                "spring.rabbitmq.listener.simple.concurrency=1",
                "spring.rabbitmq.listener.simple.max-concurrency=1",
                "spring.rabbitmq.listener.simple.prefetch=1",
                "spring.rabbitmq.listener.simple.retry.enabled=false",
                "app.messaging.rabbitmq.enabled=true",
                "app.messaging.rabbitmq.publisher-confirm-timeout=5s",
                "logging.level.com.example.triage.ticket.messaging.consumer.TicketStatusChangedEventConsumer=INFO"
})
class TicketStatusChangedEventConsumerLiveIT
                extends PostgreSQLIntegrationTestSupport {

        private static final String VHOST = "triage_failure_verify";

        private static final String ASSIGNMENT_QUEUE = RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE;

        private static final String ASSIGNMENT_DLQ = RabbitMQConstants.TICKET_ASSIGNMENT_DLQ;

        private static final String LIFECYCLE_QUEUE = RabbitMQConstants.TICKET_LIFECYCLE_QUEUE;

        private static final String LIFECYCLE_DLQ = RabbitMQConstants.TICKET_LIFECYCLE_DLQ;

        private static final TicketCategory CATEGORY = TicketCategory.TECHNICAL_SUPPORT;

        private static final Duration PROCESSING_TIMEOUT = Duration.ofSeconds(15);

        private static final Duration POLL_INTERVAL = Duration.ofMillis(100);

        @Autowired
        private TicketLifecycleService lifecycleService;

        @Autowired
        private TicketAssignmentService assignmentService;

        @Autowired
        private TicketStatusChangedEventConsumer consumer;

        @MockitoSpyBean
        private EventMessageDeserializer deserializer;

        @Autowired
        private RabbitMQEventPublisher eventPublisher;

        @Autowired
        private RabbitTemplate rabbitTemplate;

        @Autowired
        private AmqpAdmin amqpAdmin;

        @Autowired
        private ConnectionFactory connectionFactory;

        @Autowired
        private RabbitListenerEndpointRegistry listenerRegistry;

        @Autowired
        private ApplicationContext applicationContext;

        @Autowired
        private ObjectMapper objectMapper;

        @Autowired
        private TicketRepository ticketRepository;

        @Autowired
        private TicketAssignmentHistoryRepository assignmentHistoryRepository;

        @Autowired
        private TicketStatusHistoryRepository statusHistoryRepository;

        @Autowired
        private UserRepository userRepository;

        @Autowired
        private AgentProfileRepository agentProfileRepository;

        @Autowired
        private PasswordEncoder passwordEncoder;

        @Autowired
        private PlatformTransactionManager transactionManager;

        @Autowired
        private DataSource dataSource;

        private TransactionTemplate transactionTemplate;

        private TicketAssignmentTestFixtures fixtures;

        private MessageListenerContainer lifecycleListener;

        private MessageListenerContainer assignmentListener;

        private Long customerId;

        private User administrator;

        // =========================================
        // Setup and cleanup
        // =========================================

        @BeforeEach
        void setUp() {

                verifyIsolation();

                assertThat(
                                TransactionSynchronizationManager
                                                .isActualTransactionActive())
                                .isFalse();

                lifecycleListener = listenerRegistry.getListenerContainer(
                                "ticketStatusChangedEventConsumer");

                assignmentListener = listenerRegistry.getListenerContainer(
                                "ticketCreatedEventConsumer");

                assertThat(lifecycleListener).isNotNull();

                assertThat(assignmentListener).isNotNull();

                assertThat(assignmentListener.isRunning())
                                .isFalse();

                stopListener();

                verifyTopology();

                purgeQueues();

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
                                "Lifecycle Live Customer");

                Long administratorId = fixtures.createAdministrator(
                                "Lifecycle Live Administrator");

                administrator = userRepository
                                .findById(administratorId)
                                .orElseThrow();
        }

        @AfterEach
        void tearDown() {

                SecurityContextHolder.clearContext();

                verifyIsolation();

                stopListener();

                purgeQueues();

                if (fixtures != null) {

                        fixtures.cleanDatabase();
                }
        }

        // =========================================
        // LCE2E-01 — Infrastructure isolation
        // =========================================

        @Test
        void shouldUseIsolatedInfrastructure() {

                verifyIsolation();

                verifyTopology();

                assertThat(mockingDetails(consumer).isMock())
                                .isFalse();

                assertThat(mockingDetails(deserializer).isSpy())
                                .isTrue();

                assertThat(mockingDetails(assignmentService).isMock())
                                .isFalse();

                assertThat(applicationContext.getBeansOfType(
                                TicketStatusChangedEventConsumer.class))
                                .hasSize(1);

                assertThat(applicationContext.getBeansOfType(
                                TicketCreatedEventListener.class))
                                .isEmpty();

                startListener();

                assertThat(lifecycleListener.isRunning())
                                .isTrue();

                assertThat(assignmentListener.isRunning())
                                .isFalse();

                assertThat(ticketRepository.count())
                                .isZero();

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // LCE2E-02 — Actual committed event
        // =========================================

        @Test
        void shouldProcessActualCommittedLifecycleEvent(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                updateStatus(ticketId, TicketStatus.IN_PROGRESS);

                assertThat(queueDepth(LIFECYCLE_QUEUE))
                                .isEqualTo(1L);

                LifecycleSnapshot original = captureSnapshot(ticketId);

                startListener();

                awaitProcessedHistory(
                                output,
                                original.latestHistoryId(),
                                1);

                assertAllQueuesEmptyAfterStop();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);

                assertThat(original.status())
                                .isEqualTo(TicketStatus.IN_PROGRESS);

                assertThat(original.statusHistoryCount())
                                .isEqualTo(1L);
        }

        // =========================================
        // LCE2E-03 — Assigned agent
        // =========================================

        @Test
        void shouldProcessLifecycleEventWithAssignedAgent(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                Long agentId = fixtures.createAgent(
                                "Lifecycle Live Agent",
                                Set.of(CATEGORY),
                                5,
                                AgentAvailability.AVAILABLE);

                var assignment = assignmentService.autoAssign(ticketId, null);

                assertThat(assignment.changed())
                                .isTrue();

                assertThat(assignment.assignedAgentId())
                                .isEqualTo(agentId);

                updateStatus(ticketId, TicketStatus.IN_PROGRESS);

                LifecycleSnapshot original = captureSnapshot(ticketId);

                assertThat(original.assignedAgentId())
                                .isEqualTo(agentId);

                startListener();

                awaitProcessedHistory(
                                output,
                                original.latestHistoryId(),
                                1);

                assertAllQueuesEmptyAfterStop();

                assertThat(processedLines(output))
                                .anyMatch(line -> line.contains(
                                                "assignedAgentId=" + agentId + ",")
                                                && line.contains(
                                                                "statusHistoryId="
                                                                                + original.latestHistoryId()
                                                                                + ","));

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }

        // =========================================
        // LCE2E-04 — Null assigned agent
        // =========================================

        @Test
        void shouldProcessLifecycleEventWithoutAssignedAgent(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                updateStatus(ticketId, TicketStatus.IN_PROGRESS);

                LifecycleSnapshot original = captureSnapshot(ticketId);

                assertThat(original.assignedAgentId())
                                .isNull();

                startListener();

                awaitProcessedHistory(
                                output,
                                original.latestHistoryId(),
                                1);

                assertAllQueuesEmptyAfterStop();

                assertThat(processedLines(output))
                                .anyMatch(line -> line.contains("assignedAgentId=null,")
                                                && line.contains(
                                                                "statusHistoryId="
                                                                                + original.latestHistoryId()
                                                                                + ","));

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }

        // =========================================
        // LCE2E-05 — After commit
        // =========================================

        @Test
        void shouldProcessLifecycleEventOnlyAfterCommit(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                transactionTemplate.executeWithoutResult(status -> {

                        updateStatus(
                                        ticketId,
                                        TicketStatus.IN_PROGRESS);

                        assertThat(
                                        TransactionSynchronizationManager
                                                        .isActualTransactionActive())
                                        .isTrue();

                        assertThat(queueDepth(LIFECYCLE_QUEUE))
                                        .isZero();
                });

                assertThat(queueDepth(LIFECYCLE_QUEUE))
                                .isEqualTo(1L);

                LifecycleSnapshot original = captureSnapshot(ticketId);

                startListener();

                awaitProcessedHistory(
                                output,
                                original.latestHistoryId(),
                                1);

                assertAllQueuesEmptyAfterStop();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }

        // =========================================
        // LCE2E-06 — Rollback
        // =========================================

        @Test
        void shouldNotDeliverRolledBackLifecycleEvent(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                LifecycleSnapshot original = captureSnapshot(ticketId);

                transactionTemplate.executeWithoutResult(status -> {

                        updateStatus(
                                        ticketId,
                                        TicketStatus.IN_PROGRESS);

                        assertThat(queueDepth(LIFECYCLE_QUEUE))
                                        .isZero();

                        status.setRollbackOnly();
                });

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);

                assertThat(original.status())
                                .isEqualTo(TicketStatus.OPEN);

                assertThat(original.statusHistoryCount())
                                .isZero();

                assertThat(queueDepth(LIFECYCLE_QUEUE))
                                .isZero();

                assertThat(processedLines(output))
                                .isEmpty();

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // LCE2E-07 — Repeated delivery
        // =========================================

        @Test
        void shouldPreserveDatabaseStateOnRepeatedDelivery(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                updateStatus(ticketId, TicketStatus.IN_PROGRESS);

                EventEnvelope<TicketStatusChangedMessage> envelope = receiveLifecycleEnvelope();

                LifecycleSnapshot original = captureSnapshot(ticketId);

                eventPublisher.publish(envelope);

                eventPublisher.publish(envelope);

                assertThat(queueDepth(LIFECYCLE_QUEUE))
                                .isEqualTo(2L);

                startListener();

                awaitProcessedEvent(
                                output,
                                envelope.eventId(),
                                2);

                assertAllQueuesEmptyAfterStop();

                assertThat(processedEventCount(
                                output,
                                envelope.eventId()))
                                .isEqualTo(2L);

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }

        // =========================================
        // LCE2E-08 — Historical event
        // =========================================

        @Test
        void shouldProcessHistoricalEventWithoutRevertingStatus(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                updateStatus(ticketId, TicketStatus.IN_PROGRESS);

                var historicalEnvelope = receiveLifecycleEnvelope();

                updateStatus(ticketId, TicketStatus.RESOLVED);

                var latestEnvelope = receiveLifecycleEnvelope();

                LifecycleSnapshot latestState = captureSnapshot(ticketId);

                assertThat(latestState.status())
                                .isEqualTo(TicketStatus.RESOLVED);

                assertThat(latestState.statusHistoryCount())
                                .isEqualTo(2L);

                // Deliver newer event before the historical event.
                eventPublisher.publish(latestEnvelope);

                eventPublisher.publish(historicalEnvelope);

                startListener();

                awaitProcessedEvent(
                                output,
                                latestEnvelope.eventId(),
                                1);

                awaitProcessedEvent(
                                output,
                                historicalEnvelope.eventId(),
                                1);

                assertAllQueuesEmptyAfterStop();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(latestState);
        }

        // =========================================
        // LCE2E-09 — Malformed JSON
        // =========================================

        @Test
        void shouldDeadLetterMalformedJson(
                        CapturedOutput output) throws Exception {

                Long ticketId = createTicket();

                LifecycleSnapshot original = captureSnapshot(ticketId);

                startListener();

                assertDeadLetter("{ invalid-json");

                assertAllQueuesEmptyAfterStop();

                assertThat(processedLines(output))
                                .isEmpty();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }

        // =========================================
        // LCE2E-10 — Unsupported schema
        // =========================================

        @Test
        void shouldDeadLetterUnsupportedSchema(
                        CapturedOutput output) throws Exception {

                Long ticketId = createTicket();

                String original = validLifecycleJson(ticketId);

                String invalid = replaceRequired(
                                original,
                                "\"schemaVersion\":1",
                                "\"schemaVersion\":2");

                verifyRejectedMessage(
                                invalid,
                                ticketId,
                                output);
        }

        // =========================================
        // LCE2E-11 — Unexpected event type
        // =========================================

        @Test
        void shouldDeadLetterUnexpectedEventType(
                        CapturedOutput output) throws Exception {

                Long ticketId = createTicket();

                String original = validLifecycleJson(ticketId);

                String invalid = replaceRequired(
                                original,
                                "\"eventType\":\"TICKET_STATUS_CHANGED\"",
                                "\"eventType\":\"TICKET_CREATED\"");

                verifyRejectedMessage(
                                invalid,
                                ticketId,
                                output);
        }

        // =========================================
        // LCE2E-12 — Invalid payload
        // =========================================

        @Test
        void shouldDeadLetterInvalidLifecyclePayload(
                        CapturedOutput output) throws Exception {

                Long ticketId = createTicket();

                String original = validLifecycleJson(ticketId);

                LifecycleSnapshot snapshot = captureSnapshot(ticketId);

                startListener();

                for (String invalidValue : List.of(
                                "0",
                                "-1",
                                "\"123\"",
                                "123.5",
                                "true",
                                "null")) {

                        String invalid = replaceRequired(
                                        original,
                                        "\"performedByUserId\":"
                                                        + administrator.getId(),
                                        "\"performedByUserId\":"
                                                        + invalidValue);

                        assertDeadLetter(invalid);
                }

                assertAllQueuesEmptyAfterStop();

                assertThat(processedLines(output))
                                .isEmpty();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(snapshot);
        }

        // =========================================
        // LCE2E-13 — Invalid transition
        // =========================================

        @Test
        void shouldDeadLetterInvalidStatusTransition(
                        CapturedOutput output) throws Exception {

                Long ticketId = createTicket();

                String original = validLifecycleJson(ticketId);

                String invalid = replaceRequired(
                                original,
                                "\"newStatus\":\"IN_PROGRESS\"",
                                "\"newStatus\":\"CLOSED\"");

                verifyRejectedMessage(
                                invalid,
                                ticketId,
                                output);
        }

        // =========================================
        // LCE2E-14 — Recovery after rejection
        // =========================================

        @Test
        void shouldContinueProcessingAfterRejectedMessage(
                        CapturedOutput output) throws Exception {

                Long ticketId = createTicket();

                var envelope = validLifecycleEnvelope(ticketId);

                LifecycleSnapshot original = captureSnapshot(ticketId);

                startListener();

                assertDeadLetter("{ invalid-json");

                eventPublisher.publish(envelope);

                awaitProcessedEvent(
                                output,
                                envelope.eventId(),
                                1);

                assertAllQueuesEmptyAfterStop();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }

        // =========================================
        // LCE2E-15 — Multiple successful deliveries
        // =========================================

        @Test
        void shouldDrainMultipleSuccessfulDeliveries(
                        CapturedOutput output) {

                Long ticketId = createTicket();

                updateStatus(ticketId, TicketStatus.IN_PROGRESS);

                updateStatus(ticketId, TicketStatus.PENDING);

                updateStatus(ticketId, TicketStatus.IN_PROGRESS);

                updateStatus(ticketId, TicketStatus.RESOLVED);

                updateStatus(ticketId, TicketStatus.CLOSED);

                assertThat(queueDepth(LIFECYCLE_QUEUE))
                                .isEqualTo(5L);

                LifecycleSnapshot original = captureSnapshot(ticketId);

                startListener();

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> assertThat(processedLines(output))
                                                .hasSize(5));

                assertAllQueuesEmptyAfterStop();

                assertThat(original.status())
                                .isEqualTo(TicketStatus.CLOSED);

                assertThat(original.statusHistoryCount())
                                .isEqualTo(5L);

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }
        // FH-LIVE-03 — Unexpected lifecycle processing failure

        @Test
        void shouldDeadLetterUnexpectedLifecycleFailure(
                        CapturedOutput output) throws Exception {

                Long ticketId = createTicket();

                var failedEnvelope = validLifecycleEnvelope(ticketId);

                String failedJson = objectMapper
                                .writeValueAsString(failedEnvelope);

                LifecycleSnapshot original = captureSnapshot(ticketId);
                clearInvocations(deserializer);
                doThrow(new IllegalStateException(
                                "FH-LIVE-03 controlled lifecycle failure"))
                                .when(deserializer)
                                .deserialize(
                                                argThat(message -> message != null
                                                                && new String(
                                                                                message.getBody(),
                                                                                StandardCharsets.UTF_8)
                                                                                .equals(failedJson)),
                                                eq(EventType.TICKET_STATUS_CHANGED),
                                                eq(TicketStatusChangedMessage.class));

                startListener();

                assertDeadLetter(failedJson);

                assertAllQueuesEmptyAfterStop();

                assertThat(processedLines(output))
                                .isEmpty();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);

                // Prepare a different valid lifecycle event.
                Long recoveryTicketId = createTicket();

                var recoveryEnvelope = validLifecycleEnvelope(recoveryTicketId);

                LifecycleSnapshot recoverySnapshot = captureSnapshot(recoveryTicketId);

                startListener();

                eventPublisher.publish(recoveryEnvelope);

                awaitProcessedEvent(
                                output,
                                recoveryEnvelope.eventId(),
                                1);

                assertAllQueuesEmptyAfterStop();

                verify(deserializer, times(1))
                                .deserialize(
                                                argThat(message -> message != null
                                                                && new String(
                                                                                message.getBody(),
                                                                                StandardCharsets.UTF_8)
                                                                                .equals(failedJson)),
                                                eq(EventType.TICKET_STATUS_CHANGED),
                                                eq(TicketStatusChangedMessage.class));

                assertThat(processedEventCount(
                                output,
                                failedEnvelope.eventId()))
                                .isZero();

                assertThat(processedEventCount(
                                output,
                                recoveryEnvelope.eventId()))
                                .isEqualTo(1L);

                assertThat(captureSnapshot(recoveryTicketId))
                                .isEqualTo(recoverySnapshot);
        }
        // =========================================
        // Infrastructure helpers
        // =========================================

        private void verifyIsolation() {

                verifyIsolatedDatabase(dataSource);

                assertThat(connectionFactory.getVirtualHost())
                                .isEqualTo(VHOST);
        }

        private List<String> verificationQueues() {

                return List.of(
                                ASSIGNMENT_QUEUE,
                                ASSIGNMENT_DLQ,
                                LIFECYCLE_QUEUE,
                                LIFECYCLE_DLQ);
        }

        private void verifyTopology() {

                verifyIsolation();

                for (String queue : verificationQueues()) {

                        assertThat(amqpAdmin.getQueueProperties(queue))
                                        .as("Expected queue: %s", queue)
                                        .isNotNull();
                }
        }

        private void purgeQueues() {

                verifyIsolation();

                for (String queue : verificationQueues()) {

                        amqpAdmin.purgeQueue(queue, false);
                }
        }

        private void startListener() {

                verifyIsolation();

                assertThat(assignmentListener.isRunning())
                                .isFalse();

                lifecycleListener.start();

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> {

                                        assertThat(lifecycleListener.isRunning())
                                                        .isTrue();

                                        var queueInfo = amqpAdmin.getQueueInfo(
                                                        LIFECYCLE_QUEUE);

                                        assertThat(queueInfo)
                                                        .isNotNull();

                                        assertThat(queueInfo.getConsumerCount())
                                                        .isEqualTo(1);
                                });
        }

        private void stopListener() {

                if (lifecycleListener == null) {

                        return;
                }

                verifyIsolation();

                lifecycleListener.stop();

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> {

                                        assertThat(lifecycleListener.isRunning())
                                                        .isFalse();

                                        var queueInfo = amqpAdmin.getQueueInfo(
                                                        LIFECYCLE_QUEUE);

                                        if (queueInfo != null) {

                                                assertThat(queueInfo.getConsumerCount())
                                                                .isZero();
                                        }
                                });
        }

        private long queueDepth(String queue) {

                verifyIsolation();

                var queueInfo = amqpAdmin.getQueueInfo(queue);

                assertThat(queueInfo)
                                .as("Expected queue: %s", queue)
                                .isNotNull();

                return queueInfo.getMessageCount();
        }

        private void assertAllQueuesEmptyAfterStop() {

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> assertThat(queueDepth(LIFECYCLE_QUEUE))
                                                .isZero());

                stopListener();

                for (String queue : verificationQueues()) {

                        assertThat(queueDepth(queue))
                                        .as("Unexpected messages in %s", queue)
                                        .isZero();
                }

                assertThat(assignmentListener.isRunning())
                                .isFalse();
        }

        // =========================================
        // Database fixture helpers
        // =========================================

        private Long createTicket() {

                return fixtures.createUnassignedTicket(
                                customerId,
                                "Lifecycle live verification ticket",
                                CATEGORY);
        }

        private void updateStatus(
                        Long ticketId,
                        TicketStatus status) {

                lifecycleService.updateStatus(
                                ticketId,
                                new UpdateTicketStatusRequest(
                                                status,
                                                "Lifecycle live verification"),
                                administrator);
        }

        // =========================================
        // Event helpers
        // =========================================

        private EventEnvelope<TicketStatusChangedMessage> receiveLifecycleEnvelope() {

                verifyIsolation();

                assertThat(lifecycleListener.isRunning())
                                .isFalse();

                Message message = rabbitTemplate.receive(
                                LIFECYCLE_QUEUE,
                                PROCESSING_TIMEOUT.toMillis());

                assertThat(message)
                                .isNotNull();

                return deserializer.deserialize(
                                message,
                                EventType.TICKET_STATUS_CHANGED,
                                TicketStatusChangedMessage.class);
        }

        private EventEnvelope<TicketStatusChangedMessage> validLifecycleEnvelope(Long ticketId) {

                updateStatus(
                                ticketId,
                                TicketStatus.IN_PROGRESS);

                return receiveLifecycleEnvelope();
        }

        private String validLifecycleJson(Long ticketId) {

                return objectMapper.writeValueAsString(
                                validLifecycleEnvelope(ticketId));
        }

        private String replaceRequired(
                        String original,
                        String target,
                        String replacement) {

                assertThat(original)
                                .contains(target);

                String modified = original.replace(target, replacement);

                assertThat(modified)
                                .isNotEqualTo(original);

                return modified;
        }

        // =========================================
        // Successful processing log assertions
        // =========================================

        private List<String> processedLines(
                        CapturedOutput output) {

                return output.getAll()
                                .lines()
                                .filter(line -> line.contains(
                                                "Ticket status change event processed:"))
                                .toList();
        }

        private long processedEventCount(
                        CapturedOutput output,
                        UUID eventId) {

                return processedLines(output)
                                .stream()
                                .filter(line -> line.contains(
                                                "eventId=" + eventId + ","))
                                .count();
        }

        private void awaitProcessedEvent(
                        CapturedOutput output,
                        UUID eventId,
                        long expectedCount) {

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> assertThat(processedEventCount(
                                                output,
                                                eventId))
                                                .isEqualTo(expectedCount));
        }

        private void awaitProcessedHistory(
                        CapturedOutput output,
                        Long historyId,
                        long expectedCount) {

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> {

                                        long count = processedLines(output)
                                                        .stream()
                                                        .filter(line -> line.contains(
                                                                        "statusHistoryId="
                                                                                        + historyId + ","))
                                                        .count();

                                        assertThat(count)
                                                        .isEqualTo(expectedCount);
                                });
        }

        // =========================================
        // Raw publishing helper
        // =========================================

        private void publishRawMessage(
                        String json,
                        String messageId) throws Exception {

                verifyIsolation();

                MessageProperties properties = new MessageProperties();

                properties.setContentType(
                                MessageProperties.CONTENT_TYPE_JSON);

                properties.setContentEncoding("UTF-8");

                properties.setDeliveryMode(
                                MessageDeliveryMode.PERSISTENT);

                properties.setMessageId(messageId);

                Message message = new Message(
                                json.getBytes(StandardCharsets.UTF_8),
                                properties);

                CorrelationData correlation = new CorrelationData(messageId);

                rabbitTemplate.send(
                                RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                                RabbitMQConstants.TICKET_STATUS_CHANGED_ROUTING_KEY,
                                message,
                                correlation);

                var confirm = correlation.getFuture()
                                .get(5, TimeUnit.SECONDS);

                assertThat(confirm.isAck())
                                .isTrue();

                assertThat(correlation.getReturned())
                                .isNull();
        }

        // =========================================
        // Dead-letter assertions
        // =========================================

        private void assertDeadLetter(
                        String json) throws Exception {

                verifyIsolation();

                String messageId = UUID.randomUUID().toString();

                publishRawMessage(json, messageId);

                Message deadLetter = rabbitTemplate.receive(
                                LIFECYCLE_DLQ,
                                PROCESSING_TIMEOUT.toMillis());

                assertThat(deadLetter)
                                .as("Expected rejected message in lifecycle DLQ")
                                .isNotNull();

                assertThat(deadLetter.getBody())
                                .isEqualTo(
                                                json.getBytes(StandardCharsets.UTF_8));

                var properties = deadLetter.getMessageProperties();

                assertThat(properties.getMessageId())
                                .isEqualTo(messageId);

                assertThat(properties.getReceivedExchange())
                                .isEqualTo(
                                                RabbitMQConstants.TICKET_DEAD_LETTER_EXCHANGE);

                assertThat(properties.getReceivedRoutingKey())
                                .isEqualTo(
                                                RabbitMQConstants.TICKET_LIFECYCLE_FAILED_ROUTING_KEY);

                var deaths = properties.getXDeathHeader();

                assertThat(deaths)
                                .isNotNull()
                                .hasSize(1);

                var death = deaths.getFirst();

                assertThat(death.get("reason"))
                                .isEqualTo("rejected");

                assertThat(death.get("queue"))
                                .isEqualTo(LIFECYCLE_QUEUE);

                assertThat(((Number) death.get("count")).longValue())
                                .isEqualTo(1L);

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> assertThat(queueDepth(LIFECYCLE_QUEUE))
                                                .isZero());
        }

        private void verifyRejectedMessage(
                        String invalidJson,
                        Long ticketId,
                        CapturedOutput output) throws Exception {

                LifecycleSnapshot original = captureSnapshot(ticketId);

                startListener();

                assertDeadLetter(invalidJson);

                assertAllQueuesEmptyAfterStop();

                assertThat(processedLines(output))
                                .isEmpty();

                assertThat(captureSnapshot(ticketId))
                                .isEqualTo(original);
        }

        // =========================================
        // Database snapshot
        // =========================================

        private LifecycleSnapshot captureSnapshot(
                        Long ticketId) {

                return Objects.requireNonNull(
                                transactionTemplate.execute(status -> {

                                        var ticket = ticketRepository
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
                                                        statusHistoryRepository
                                                                        .countByTicket_Id(ticketId),
                                                        assignmentHistoryRepository
                                                                        .countByTicket_Id(ticketId),
                                                        ticketRepository.count(),
                                                        statusHistoryRepository.count(),
                                                        assignmentHistoryRepository.count());
                                }));
        }

        private record LifecycleSnapshot(
                        TicketStatus status,
                        LocalDateTime updatedAt,
                        Long assignedAgentId,
                        LocalDateTime assignedAt,
                        Long latestHistoryId,
                        long statusHistoryCount,
                        long assignmentHistoryCount,
                        long totalTicketCount,
                        long totalStatusHistoryCount,
                        long totalAssignmentHistoryCount) {
        }
}
