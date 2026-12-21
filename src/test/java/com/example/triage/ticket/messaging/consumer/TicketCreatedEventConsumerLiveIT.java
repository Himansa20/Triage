
package com.example.triage.ticket.messaging.consumer;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.infrastructure.AgentProfileRepository;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.shared.messaging.config.RabbitMQConstants;
import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.shared.messaging.publisher.RabbitMQEventPublisher;
import static org.mockito.Mockito.clearInvocations;
import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.TicketAssignmentTestFixtures;

import com.example.triage.ticket.api.dto.CreateTicketRequest;
import com.example.triage.ticket.application.TicketService;
import com.example.triage.ticket.application.TicketAssignmentService;
import com.example.triage.ticket.application.IntelligentRoutingService;
import com.example.triage.ticket.application.event.TicketCreatedEventListener;

import com.example.triage.ticket.domain.AssignmentAction;
import com.example.triage.ticket.domain.AssignmentType;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;

import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;

import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.amqp.core.MessageListenerContainer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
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
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mockingDetails;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;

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
                "app.messaging.rabbitmq.publisher-confirm-timeout=5s"
})
class TicketCreatedEventConsumerLiveIT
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
        private TicketService ticketService;

        @MockitoSpyBean
        private TicketAssignmentService assignmentService;

        @Autowired
        private IntelligentRoutingService routingService;

        @Autowired
        private TicketCreatedEventConsumer consumer;

        @Autowired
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
        private TicketAssignmentHistoryRepository historyRepository;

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

        private MessageListenerContainer listener;

        private Long customerId;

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

                listener = listenerRegistry.getListenerContainer(
                                "ticketCreatedEventConsumer");

                assertThat(listener).isNotNull();

                stopListener();

                verifyTopology();

                purgeQueues();

                transactionTemplate = new TransactionTemplate(transactionManager);

                fixtures = new TicketAssignmentTestFixtures(
                                userRepository,
                                agentProfileRepository,
                                ticketRepository,
                                historyRepository,
                                passwordEncoder,
                                transactionManager,
                                dataSource,
                                statusHistoryRepository);

                fixtures.cleanDatabase();

                customerId = fixtures.createCustomer(
                                "Live Consumer Customer");

                var customer = userRepository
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

                startListener();
        }

        @AfterEach
        void tearDown() {

                SecurityContextHolder.clearContext();

                verifyIsolation();

                // Stop delivery before touching database fixtures.
                stopListener();

                purgeQueues();

                if (fixtures != null) {
                        fixtures.cleanDatabase();
                }
        }

        // =========================================
        // E2E-01 — Infrastructure isolation
        // =========================================

        @Test
        void shouldUseIsolatedInfrastructure() {

                verifyIsolation();

                verifyTopology();

                assertThat(mockingDetails(consumer).isMock())
                                .isFalse();

                assertThat(mockingDetails(deserializer).isMock())
                                .isFalse();

                assertThat(mockingDetails(assignmentService).isSpy())
                                .isTrue();

                assertThat(mockingDetails(routingService).isMock())
                                .isFalse();

                assertThat(mockingDetails(eventPublisher).isMock())
                                .isFalse();

                assertThat(applicationContext.getBeansOfType(
                                TicketCreatedEventListener.class))
                                .isEmpty();

                assertThat(listener.isRunning())
                                .isTrue();

                assertThat(ticketRepository.count())
                                .isZero();

                assertThat(historyRepository.count())
                                .isZero();

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-02 — Actual ticket creation
        // =========================================

        @Test
        void shouldAutomaticallyAssignNewlyCreatedTicket() {

                Long agentId = createAgent(5);

                Long ticketId = createActualTicket();

                awaitAssigned(ticketId, agentId);

                assertAllQueuesEmptyAfterStop();

                assertAssigned(ticketId, agentId);

                assertSingleHistory(ticketId, agentId);
        }

        // =========================================
        // E2E-03 — Persisted assignment history
        // =========================================

        @Test
        void shouldPersistAutomaticAssignmentHistory() {

                Long agentId = createAgent(5);

                Long ticketId = createActualTicket();

                awaitAssigned(ticketId, agentId);

                assertAllQueuesEmptyAfterStop();

                assertSingleHistory(ticketId, agentId);

                assertThat(historyRepository.count())
                                .isEqualTo(1L);
        }

        // =========================================
        // E2E-04 — Before transaction commit
        // =========================================

        @Test
        void shouldProcessCreationOnlyAfterCommit() {

                Long agentId = createAgent(5);

                // Prevent the consumer from hiding an early publication.
                stopListener();

                Long ticketId = Objects.requireNonNull(
                                transactionTemplate.execute(status -> {

                                        Long id = createActualTicket();

                                        assertThat(
                                                        TransactionSynchronizationManager
                                                                        .isActualTransactionActive())
                                                        .isTrue();

                                        assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                                        .isZero();

                                        assertThat(historyRepository.count())
                                                        .isZero();

                                        return id;
                                }));

                assertThat(ticketRepository.existsById(ticketId))
                                .isTrue();

                assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                .isEqualTo(1);

                startListener();

                awaitAssigned(ticketId, agentId);

                assertAllQueuesEmptyAfterStop();

                assertSingleHistory(ticketId, agentId);
        }

        // =========================================
        // E2E-05 — Rolled-back ticket creation
        // =========================================

        @Test
        void shouldNotProcessRolledBackTicketCreation() {

                createAgent(5);

                stopListener();

                Long ticketId = Objects.requireNonNull(
                                transactionTemplate.execute(status -> {

                                        Long id = createActualTicket();

                                        assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                                        .isZero();

                                        status.setRollbackOnly();

                                        return id;
                                }));

                assertThat(ticketRepository.existsById(ticketId))
                                .isFalse();

                assertThat(historyRepository.count())
                                .isZero();

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-06 — Duplicate delivery
        // =========================================

        @Test
        void shouldNotDuplicateAssignmentOnRepeatedDelivery() {

                Long agentId = createAgent(5);

                Long ticketId = createFixtureTicket();

                EventEnvelope<TicketCreatedMessage> envelope = createdEnvelope(ticketId);

                eventPublisher.publish(envelope);

                awaitAssigned(ticketId, agentId);

                awaitAssignmentQueueDrained();

                stopListener();

                AssignmentSnapshot original = captureAssignment(ticketId);

                // Queue the exact same event ID again.
                eventPublisher.publish(envelope);

                assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                .isEqualTo(1);

                startListener();

                // FIFO barrier confirms processing progressed past duplicate.
                processBarrierTicket(agentId);

                assertAllQueuesEmptyAfterStop();

                assertThat(captureAssignment(ticketId))
                                .isEqualTo(original);

                assertSingleHistory(ticketId, agentId);
        }

        // =========================================
        // E2E-07 — Existing assignment
        // =========================================

        @Test
        void shouldPreserveExistingAssignment() {

                Long agentId = createAgent(5);

                Long ticketId = createFixtureTicket();

                var response = assignmentService.autoAssign(
                                ticketId,
                                null);

                assertThat(response.changed())
                                .isTrue();

                AssignmentSnapshot original = captureAssignment(ticketId);

                eventPublisher.publish(
                                createdEnvelope(ticketId));

                processBarrierTicket(agentId);

                assertAllQueuesEmptyAfterStop();

                assertThat(captureAssignment(ticketId))
                                .isEqualTo(original);

                assertSingleHistory(ticketId, agentId);
        }

        // =========================================
        // E2E-08 — No eligible agent
        // =========================================

        @Test
        void shouldAcknowledgeEventWhenNoAgentIsAvailable() {

                stopListener();

                Long ticketId = createFixtureTicket();

                eventPublisher.publish(
                                createdEnvelope(ticketId));

                assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                .isEqualTo(1);

                startListener();

                awaitAssignmentQueueDrained();

                assertAllQueuesEmptyAfterStop();

                assertUnassigned(ticketId);

                assertThat(historyRepository.count())
                                .isZero();
        }

        // =========================================
        // E2E-09 — Exhausted capacity
        // =========================================

        @Test
        void shouldAcknowledgeEventWhenCapacityIsExhausted() {

                Long agentId = createAgent(1);

                Long workloadTicket = createActualTicket();

                awaitAssigned(workloadTicket, agentId);

                awaitAssignmentQueueDrained();

                stopListener();

                Long targetTicket = createFixtureTicket();

                eventPublisher.publish(
                                createdEnvelope(targetTicket));

                assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                .isEqualTo(1);

                startListener();

                awaitAssignmentQueueDrained();

                assertAllQueuesEmptyAfterStop();

                assertUnassigned(targetTicket);

                assertThat(routingService.countActiveTickets(agentId))
                                .isEqualTo(1L);

                assertThat(historyRepository.count())
                                .isEqualTo(1L);
        }

        // =========================================
        // E2E-10 — Malformed JSON
        // =========================================

        @Test
        void shouldDeadLetterMalformedJson() throws Exception {

                createAgent(5);

                Long ticketId = createFixtureTicket();

                assertDeadLetter("{ invalid-json");

                assertUnassigned(ticketId);

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-11 — Unsupported schema
        // =========================================

        @Test
        void shouldDeadLetterUnsupportedSchema() throws Exception {

                createAgent(5);

                Long ticketId = createFixtureTicket();

                String original = validJson(ticketId);

                String invalid = original.replace(
                                "\"schemaVersion\":1",
                                "\"schemaVersion\":2");

                assertThat(invalid).isNotEqualTo(original);

                assertDeadLetter(invalid);

                assertUnassigned(ticketId);

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-12 — Unexpected event type
        // =========================================

        @Test
        void shouldDeadLetterUnexpectedEventType() throws Exception {

                createAgent(5);

                Long ticketId = createFixtureTicket();

                String original = validJson(ticketId);

                String invalid = original.replace(
                                "TICKET_CREATED",
                                "TICKET_STATUS_CHANGED");

                assertThat(invalid).isNotEqualTo(original);

                assertDeadLetter(invalid);

                assertUnassigned(ticketId);

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-13 — Invalid ticket ID
        // =========================================

        @Test
        void shouldDeadLetterInvalidTicketIds() throws Exception {

                createAgent(5);

                Long ticketId = createFixtureTicket();

                String original = validJson(ticketId);

                for (String invalidValue : List.of(
                                "0",
                                "-1",
                                "\"" + ticketId + "\"",
                                ticketId + ".9",
                                ticketId + ".0")) {

                        String invalid = original.replace(
                                        "\"ticketId\":" + ticketId,
                                        "\"ticketId\":" + invalidValue);

                        assertThat(invalid).isNotEqualTo(original);

                        assertDeadLetter(invalid);

                        assertUnassigned(ticketId);
                }

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-14 — Missing ticket
        // =========================================

        @Test
        void shouldDeadLetterNonexistentTicket() throws Exception {

                assertThat(ticketRepository.existsById(Long.MAX_VALUE))
                                .isFalse();

                assertDeadLetter(
                                validJson(Long.MAX_VALUE));

                assertThat(historyRepository.count())
                                .isZero();

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-15 — Non-assignable ticket
        // =========================================

        @Test
        void shouldDeadLetterNonAssignableTicket() throws Exception {

                createAgent(5);

                Long ticketId = createFixtureTicket();

                transactionTemplate.executeWithoutResult(status -> {

                        var ticket = ticketRepository
                                        .findById(ticketId)
                                        .orElseThrow();

                        ticket.updateStatus(TicketStatus.IN_PROGRESS);

                        ticket.updateStatus(TicketStatus.RESOLVED);

                        ticketRepository.saveAndFlush(ticket);
                });

                assertDeadLetter(validJson(ticketId));

                assertUnassigned(ticketId);

                assertThat(ticketRepository.findById(ticketId)
                                .orElseThrow()
                                .getStatus())
                                .isEqualTo(TicketStatus.RESOLVED);

                assertAllQueuesEmptyAfterStop();
        }

        // =========================================
        // E2E-16 — Multiple events and capacity
        // =========================================

        @Test
        void shouldRespectCapacityAcrossMultipleEvents() {

                Long agentA = createAgent(1);

                Long agentB = fixtures.createAgent(
                                "Second Live Agent",
                                Set.of(CATEGORY),
                                2,
                                AgentAvailability.AVAILABLE);

                stopListener();

                Long ticketA = createActualTicket();
                Long ticketB = createActualTicket();
                Long ticketC = createActualTicket();
                Long ticketD = createActualTicket();

                assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                .isEqualTo(4);

                startListener();

                awaitAssigned(ticketA, agentA);

                awaitAssigned(ticketB, agentB);

                awaitAssigned(ticketC, agentB);

                awaitAssignmentQueueDrained();

                assertAllQueuesEmptyAfterStop();

                assertUnassigned(ticketD);

                assertSingleHistory(ticketA, agentA);
                assertSingleHistory(ticketB, agentB);
                assertSingleHistory(ticketC, agentB);

                assertThat(routingService.countActiveTickets(agentA))
                                .isEqualTo(1L);

                assertThat(routingService.countActiveTickets(agentB))
                                .isEqualTo(2L);

                assertThat(historyRepository.count())
                                .isEqualTo(3L);

                assertThat(ticketRepository.count())
                                .isEqualTo(4L);
        }

        // =========================================
        // E2E-17 — Recovery after rejection
        // =========================================

        @Test
        void shouldContinueProcessingAfterRejectedMessage()
                        throws Exception {

                Long agentId = createAgent(5);

                assertDeadLetter("{ invalid-json");

                Long ticketId = createActualTicket();

                awaitAssigned(ticketId, agentId);

                assertAllQueuesEmptyAfterStop();

                assertSingleHistory(ticketId, agentId);
        }

        // =========================================
        // E2E-18 — Successful queue drainage
        // =========================================

        @Test
        void shouldDrainSuccessfulDeliveries() {

                Long agentId = createAgent(5);

                stopListener();

                Long first = createActualTicket();
                Long second = createActualTicket();
                Long third = createActualTicket();

                assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                .isEqualTo(3);

                startListener();

                awaitAssigned(first, agentId);
                awaitAssigned(second, agentId);
                awaitAssigned(third, agentId);

                awaitAssignmentQueueDrained();

                assertAllQueuesEmptyAfterStop();

                assertThat(historyRepository.count())
                                .isEqualTo(3L);

                assertThat(routingService.countActiveTickets(agentId))
                                .isEqualTo(3L);
        }
        // FH-LIVE-01 — Unexpected assignment processing failure

        @Test
        void shouldDeadLetterUnexpectedAssignmentFailure()
                        throws Exception {

                Long agentId = createAgent(5);
                Long ticketId = createFixtureTicket();

                doThrow(new IllegalStateException(
                                "FH-LIVE-01 controlled processing failure"))
                                .when(assignmentService)
                                .autoAssign(ticketId, null);

                assertDeadLetter(validJson(ticketId));

                assertUnassigned(ticketId);

                assertThat(historyRepository.count())
                                .isZero();

                assertThat(routingService.countActiveTickets(agentId))
                                .isZero();

                // Verify recovery with a different valid ticket.
                Long recoveryTicketId = createActualTicket();

                awaitAssigned(recoveryTicketId, agentId);

                assertAllQueuesEmptyAfterStop();

                verify(assignmentService, times(1))
                                .autoAssign(ticketId, null);

                verify(assignmentService, times(1))
                                .autoAssign(recoveryTicketId, null);

                assertUnassigned(ticketId);

                assertSingleHistory(recoveryTicketId, agentId);

                assertThat(historyRepository.count())
                                .isEqualTo(1L);
        }

        // FH-LIVE-02 — PostgreSQL failure and transaction rollback
        // FH-LIVE-02 — PostgreSQL failure and transaction rollback

        @Test
        void shouldRollbackAssignmentOnDatabaseFailure(
                        CapturedOutput output) throws Exception {

                verifyIsolation();

                Long agentId = createAgent(5);
                Long ticketId = createFixtureTicket();

                var original = ticketRepository
                                .findById(ticketId)
                                .orElseThrow();

                Long originalVersion = original.getVersion();

                LocalDateTime originalUpdatedAt = original.getUpdatedAt();

                long originalStatusHistoryCount = statusHistoryRepository.count();

                JdbcTemplate jdbc = new JdbcTemplate(dataSource);

                try {
                        stopListener();

                        installAssignmentFailureTrigger(jdbc, ticketId);

                        startListener();

                        assertDeadLetter(validJson(ticketId));

                        assertAllQueuesEmptyAfterStop();
                        assertThat(output.getAll())
                                        .contains("FH-LIVE-02 controlled database failure");
                        verify(assignmentService, times(1))
                                        .autoAssign(ticketId, null);

                        assertUnassigned(ticketId);

                        var afterFailure = ticketRepository
                                        .findById(ticketId)
                                        .orElseThrow();

                        assertThat(afterFailure.getVersion())
                                        .isEqualTo(originalVersion);

                        assertThat(afterFailure.getUpdatedAt())
                                        .isEqualTo(originalUpdatedAt);

                        assertThat(afterFailure.getStatus())
                                        .isEqualTo(TicketStatus.OPEN);

                        assertThat(historyRepository.count())
                                        .isZero();

                        assertThat(statusHistoryRepository.count())
                                        .isEqualTo(originalStatusHistoryCount);

                        assertThat(routingService.countActiveTickets(agentId))
                                        .isZero();

                } finally {

                        stopListener();

                        removeAssignmentFailureTrigger(jdbc);
                }

                // A separate valid event must succeed after cleanup.
                startListener();

                Long recoveryTicketId = createActualTicket();

                awaitAssigned(recoveryTicketId, agentId);

                assertAllQueuesEmptyAfterStop();

                assertUnassigned(ticketId);

                assertSingleHistory(recoveryTicketId, agentId);

                assertThat(historyRepository.count())
                                .isEqualTo(1L);

                verify(assignmentService, times(1))
                                .autoAssign(ticketId, null);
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

        private void installAssignmentFailureTrigger(
                        JdbcTemplate jdbc,
                        Long ticketId) {

                verifyIsolation();

                assertThat(listener.isRunning())
                                .isFalse();

                assertThat(ticketId)
                                .isPositive();

                jdbc.execute("""
                                CREATE FUNCTION public.triage_test_fail_assignment()
                                RETURNS trigger
                                LANGUAGE plpgsql
                                AS $$
                                BEGIN
                                    IF NEW.ticket_id = %d THEN
                                        RAISE EXCEPTION
                                            'FH-LIVE-02 controlled database failure'
                                            USING ERRCODE = '40001';
                                    END IF;

                                    RETURN NEW;
                                END;
                                $$;
                                """.formatted(ticketId));

                jdbc.execute("""
                                CREATE TRIGGER triage_test_assignment_failure
                                BEFORE INSERT
                                ON public.ticket_assignment_history
                                FOR EACH ROW
                                EXECUTE FUNCTION
                                    public.triage_test_fail_assignment();
                                """);
        }

        private void removeAssignmentFailureTrigger(
                        JdbcTemplate jdbc) {

                verifyIsolation();

                assertThat(listener.isRunning())
                                .isFalse();

                jdbc.execute("""
                                DROP TRIGGER IF EXISTS
                                    triage_test_assignment_failure
                                ON public.ticket_assignment_history;
                                """);

                jdbc.execute("""
                                DROP FUNCTION IF EXISTS
                                    public.triage_test_fail_assignment();
                                """);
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

                listener.start();

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> {

                                        assertThat(listener.isRunning())
                                                        .isTrue();

                                        var queueInfo = amqpAdmin.getQueueInfo(
                                                        ASSIGNMENT_QUEUE);

                                        assertThat(queueInfo)
                                                        .isNotNull();

                                        assertThat(queueInfo.getConsumerCount())
                                                        .isEqualTo(1);
                                });
        }

        private void stopListener() {

                if (listener != null) {

                        verifyIsolation();

                        listener.stop();

                        await()
                                        .atMost(PROCESSING_TIMEOUT)
                                        .pollInterval(POLL_INTERVAL)
                                        .untilAsserted(() -> {

                                                assertThat(listener.isRunning())
                                                                .isFalse();

                                                var queueInfo = amqpAdmin.getQueueInfo(
                                                                ASSIGNMENT_QUEUE);

                                                if (queueInfo != null) {

                                                        assertThat(queueInfo.getConsumerCount())
                                                                        .isZero();
                                                }
                                        });
                }
        }

        private long queueDepth(String queue) {

                verifyIsolation();

                var queueInfo = amqpAdmin.getQueueInfo(queue);

                assertThat(queueInfo)
                                .as("Queue must exist: %s", queue)
                                .isNotNull();

                return queueInfo.getMessageCount();
        }

        private void awaitAssignmentQueueDrained() {

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> assertThat(queueDepth(ASSIGNMENT_QUEUE))
                                                .isZero());
        }

        private void assertAllQueuesEmptyAfterStop() {

                awaitAssignmentQueueDrained();

                stopListener();

                for (String queue : verificationQueues()) {

                        assertThat(queueDepth(queue))
                                        .as("Unexpected messages in %s", queue)
                                        .isZero();
                }
        }

        // =========================================
        // Fixture helpers
        // =========================================

        private Long createAgent(int capacity) {

                return fixtures.createAgent(
                                "Available Live Consumer Agent",
                                Set.of(CATEGORY),
                                capacity,
                                AgentAvailability.AVAILABLE);
        }

        private Long createActualTicket() {

                return ticketService.createTicket(
                                new CreateTicketRequest(
                                                "Live consumer verification",
                                                "Actual RabbitMQ consumer integration test",
                                                CATEGORY))
                                .getId();
        }

        private Long createFixtureTicket() {

                return fixtures.createUnassignedTicket(
                                customerId,
                                "Live consumer fixture",
                                CATEGORY);
        }

        private void processBarrierTicket(Long expectedAgentId) {

                Long barrierTicket = createActualTicket();

                awaitAssigned(barrierTicket, expectedAgentId);

                awaitAssignmentQueueDrained();
        }

        // =========================================
        // Publishing helpers
        // =========================================

        private EventEnvelope<TicketCreatedMessage> createdEnvelope(
                        Long ticketId) {

                return EventEnvelope.create(
                                EventType.TICKET_CREATED,
                                Instant.now(),
                                new TicketCreatedMessage(ticketId));
        }

        private String validJson(Long ticketId) {

                return objectMapper.writeValueAsString(
                                createdEnvelope(ticketId));
        }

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
                                RabbitMQConstants.TICKET_CREATED_ROUTING_KEY,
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

        private void assertDeadLetter(String json)
                        throws Exception {

                String messageId = UUID.randomUUID().toString();

                long originalHistoryCount = historyRepository.count();

                publishRawMessage(json, messageId);

                Message deadLetter = rabbitTemplate.receive(
                                ASSIGNMENT_DLQ,
                                PROCESSING_TIMEOUT.toMillis());

                assertThat(deadLetter)
                                .as("Expected rejected message in assignment DLQ")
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
                                                RabbitMQConstants.TICKET_ASSIGNMENT_FAILED_ROUTING_KEY);

                var deaths = properties.getXDeathHeader();

                assertThat(deaths)
                                .isNotNull()
                                .hasSize(1);

                var death = deaths.getFirst();

                assertThat(death.get("reason"))
                                .isEqualTo("rejected");

                assertThat(death.get("queue"))
                                .isEqualTo(ASSIGNMENT_QUEUE);

                assertThat(((Number) death.get("count")).longValue())
                                .isEqualTo(1L);

                assertThat(historyRepository.count())
                                .isEqualTo(originalHistoryCount);

                awaitAssignmentQueueDrained();
        }

        // =========================================
        // Database assertions
        // =========================================

        private void awaitAssigned(
                        Long ticketId,
                        Long agentId) {

                await()
                                .atMost(PROCESSING_TIMEOUT)
                                .pollInterval(POLL_INTERVAL)
                                .untilAsserted(() -> assertAssigned(ticketId, agentId));
        }

        private void assertAssigned(
                        Long ticketId,
                        Long agentId) {

                transactionTemplate.executeWithoutResult(status -> {

                        var ticket = ticketRepository
                                        .findById(ticketId)
                                        .orElseThrow();

                        assertThat(ticket.isAssigned())
                                        .isTrue();

                        assertThat(ticket.getAssignedAgent().getId())
                                        .isEqualTo(agentId);

                        assertThat(ticket.getAssignmentType())
                                        .isEqualTo(AssignmentType.AUTOMATIC);

                        assertThat(ticket.getAssignedAt())
                                        .isNotNull();

                        assertThat(ticket.getStatus())
                                        .isEqualTo(TicketStatus.OPEN);
                });
        }

        private void assertUnassigned(Long ticketId) {

                transactionTemplate.executeWithoutResult(status -> {

                        var ticket = ticketRepository
                                        .findById(ticketId)
                                        .orElseThrow();

                        assertThat(ticket.isAssigned())
                                        .isFalse();

                        assertThat(ticket.getAssignedAgent())
                                        .isNull();

                        assertThat(ticket.getAssignmentType())
                                        .isNull();

                        assertThat(ticket.getAssignedAt())
                                        .isNull();

                        assertThat(historyRepository.countByTicket_Id(
                                        ticketId))
                                        .isZero();
                });
        }

        private void assertSingleHistory(
                        Long ticketId,
                        Long agentId) {

                transactionTemplate.executeWithoutResult(status -> {

                        var history = historyRepository
                                        .findByTicket_IdOrderByCreatedAtDescIdDesc(
                                                        ticketId);

                        assertThat(history).hasSize(1);

                        var record = history.getFirst();

                        assertThat(record.getNewAgent().getId())
                                        .isEqualTo(agentId);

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

        private AssignmentSnapshot captureAssignment(
                        Long ticketId) {

                return transactionTemplate.execute(status -> {

                        var ticket = ticketRepository
                                        .findById(ticketId)
                                        .orElseThrow();

                        var history = historyRepository
                                        .findByTicket_IdOrderByCreatedAtDescIdDesc(
                                                        ticketId);

                        assertThat(history).hasSize(1);

                        return new AssignmentSnapshot(
                                        ticket.getAssignedAgent().getId(),
                                        ticket.getAssignmentType(),
                                        ticket.getAssignedAt(),
                                        ticket.getUpdatedAt(),
                                        ticket.getStatus(),
                                        history.getFirst().getId());
                });
        }

        private record AssignmentSnapshot(
                        Long agentId,
                        AssignmentType assignmentType,
                        LocalDateTime assignedAt,
                        LocalDateTime updatedAt,
                        TicketStatus status,
                        Long historyId) {
        }
}
