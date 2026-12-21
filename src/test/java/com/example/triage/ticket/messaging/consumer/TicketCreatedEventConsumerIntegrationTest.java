
package com.example.triage.ticket.messaging.consumer;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.TicketAssignmentTestFixtures;

import com.example.triage.ticket.application.IntelligentRoutingService;
import com.example.triage.ticket.application.TicketAssignmentService;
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

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.ObjectMapper;

import javax.sql.DataSource;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static org.mockito.Mockito.mockingDetails;

@SpringBootTest(properties = {
        "app.messaging.rabbitmq.enabled=true",
        "spring.rabbitmq.host=127.0.0.1",
        "spring.rabbitmq.port=1",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "spring.rabbitmq.listener.direct.auto-startup=false"
})
class TicketCreatedEventConsumerIntegrationTest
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
    private TicketStatusHistoryRepository ticketStatusHistoryRepository;

    @Autowired
    private PasswordEncoder passwordEncoder;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private DataSource dataSource;

    @Autowired
    private ApplicationContext applicationContext;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EventMessageDeserializer deserializer;

    @Autowired
    private TicketCreatedEventConsumer consumer;

    @Autowired
    private TicketAssignmentService assignmentService;

    @Autowired
    private IntelligentRoutingService intelligentRoutingService;

    @Autowired
    private RabbitListenerEndpointRegistry listenerRegistry;

    private TicketAssignmentTestFixtures fixtures;

    private TransactionTemplate transactionTemplate;

    private Long customerId;

    // =========================
    // Test setup and cleanup
    // =========================

    @BeforeEach
    void setUp() {

        verifyIsolatedDatabase(dataSource);

        assertThat(
                TransactionSynchronizationManager
                        .isActualTransactionActive())
                .isFalse();

        transactionTemplate = new TransactionTemplate(transactionManager);

        fixtures = new TicketAssignmentTestFixtures(
                userRepository,
                agentProfileRepository,
                ticketRepository,
                assignmentHistoryRepository,
                passwordEncoder,
                transactionManager,
                dataSource,
                ticketStatusHistoryRepository);

        fixtures.cleanDatabase();

        customerId = fixtures.createCustomer(
                "Consumer Integration Customer");
    }

    @AfterEach
    void tearDown() {

        if (fixtures != null) {

            verifyIsolatedDatabase(dataSource);

            fixtures.cleanDatabase();
        }
    }

    // CIT-01
    @Test
    void shouldUseIsolatedDatabaseAndRealComponents() {

        verifyIsolatedDatabase(dataSource);

        assertThat(mockingDetails(consumer).isMock())
                .isFalse();

        assertThat(mockingDetails(deserializer).isMock())
                .isFalse();

        assertThat(mockingDetails(assignmentService).isMock())
                .isFalse();

        assertThat(
                mockingDetails(intelligentRoutingService)
                        .isMock())
                .isFalse();

        assertThat(applicationContext.getBeansOfType(
                TicketCreatedEventConsumer.class))
                .hasSize(1);

        assertThat(applicationContext.getBeansOfType(
                TicketCreatedEventListener.class))
                .isEmpty();

        var listenerContainer = listenerRegistry.getListenerContainer(
                "ticketCreatedEventConsumer");

        assertThat(listenerContainer)
                .isNotNull();

        assertThat(listenerContainer.isRunning())
                .isFalse();

        assertThat(ticketRepository.count())
                .isZero();

        assertThat(assignmentHistoryRepository.count())
                .isZero();
    }

    // CIT-02
    @Test
    void shouldAutomaticallyAssignTicketFromCreationEvent() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-02 Automatic assignment");

        assertUnassigned(ticketId);

        consumer.handleTicketCreated(
                validMessage(ticketId));

        assertAssigned(ticketId, agentId);

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        agentId))
                .isEqualTo(1L);
    }

    // CIT-03
    @Test
    void shouldPersistAssignmentDetails() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-03 Assignment persistence");

        consumer.handleTicketCreated(
                validMessage(ticketId));

        assertAssigned(ticketId, agentId);

        transactionTemplate.executeWithoutResult(status -> {

            var ticket = ticketRepository
                    .findById(ticketId)
                    .orElseThrow();

            assertThat(ticket.getAssignedAt())
                    .isNotNull();

            assertThat(ticket.getAssignmentType())
                    .isEqualTo(AssignmentType.AUTOMATIC);

            assertThat(ticket.getStatus())
                    .isEqualTo(TicketStatus.OPEN);

            assertThat(ticket.getCustomer().getId())
                    .isEqualTo(customerId);

            assertThat(ticket.getCategory())
                    .isEqualTo(CATEGORY);
        });
    }

    // CIT-04
    @Test
    void shouldPersistSingleAutomaticAssignmentHistory() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-04 Assignment history");

        consumer.handleTicketCreated(
                validMessage(ticketId));

        assertSingleAutomaticHistory(
                ticketId,
                agentId);

        assertThat(assignmentHistoryRepository.count())
                .isEqualTo(1L);
    }

    // CIT-05
    @Test
    void shouldRecordSystemGeneratedAssignmentWithoutActor() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-05 System assignment");

        consumer.handleTicketCreated(
                validMessage(ticketId));

        transactionTemplate.executeWithoutResult(status -> {

            var history = assignmentHistoryRepository
                    .findByTicket_IdOrderByCreatedAtDescIdDesc(
                            ticketId);

            assertThat(history)
                    .hasSize(1);

            var record = history.getFirst();

            assertThat(record.getPerformedBy())
                    .isNull();

            assertThat(record.getNewAgent().getId())
                    .isEqualTo(agentId);

            assertThat(record.getAssignmentType())
                    .isEqualTo(AssignmentType.AUTOMATIC);
        });
    }

    // CIT-06
    @Test
    void shouldNotDuplicateAssignmentOnRepeatedDelivery() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-06 Duplicate delivery");

        Message duplicateMessage = validMessage(ticketId);

        consumer.handleTicketCreated(
                duplicateMessage);

        assertAssigned(ticketId, agentId);

        assertSingleAutomaticHistory(
                ticketId,
                agentId);

        AssignmentSnapshot original = captureAssignment(ticketId);

        consumer.handleTicketCreated(
                duplicateMessage);

        AssignmentSnapshot afterDuplicate = captureAssignment(ticketId);

        assertThat(afterDuplicate)
                .isEqualTo(original);

        assertThat(
                assignmentHistoryRepository.countByTicket_Id(
                        ticketId))
                .isEqualTo(1L);

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        agentId))
                .isEqualTo(1L);
    }

    // CIT-07
    @Test
    void shouldPreserveExistingAssignment() {

        Long originalAgentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-07 Existing assignment");

        var initialResponse = assignmentService.autoAssign(
                ticketId,
                null);

        assertThat(initialResponse.changed())
                .isTrue();

        assertThat(initialResponse.assignedAgentId())
                .isEqualTo(originalAgentId);

        Long alternativeAgentId = fixtures.createAgent(
                "Alternative Available Agent",
                Set.of(CATEGORY),
                5,
                AgentAvailability.AVAILABLE);

        AssignmentSnapshot original = captureAssignment(ticketId);

        consumer.handleTicketCreated(
                validMessage(ticketId));

        assertThat(captureAssignment(ticketId))
                .isEqualTo(original);

        assertAssigned(
                ticketId,
                originalAgentId);

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        alternativeAgentId))
                .isZero();

        assertThat(
                assignmentHistoryRepository.countByTicket_Id(
                        ticketId))
                .isEqualTo(1L);
    }

    // CIT-08
    @Test
    void shouldRemainUnassignedWhenNoEligibleAgentExists() {

        Long ticketId = createTicket(
                "CIT-08 No eligible agent");

        assertThat(agentProfileRepository.count())
                .isZero();

        assertThatCode(() -> consumer.handleTicketCreated(
                validMessage(ticketId)))
                .doesNotThrowAnyException();

        assertUnassigned(ticketId);

        assertThat(assignmentHistoryRepository.count())
                .isZero();
    }

    // CIT-09
    @Test
    void shouldExcludeOfflineAgentFromRouting() {

        Long offlineAgentId = fixtures.createAgent(
                "Offline Consumer Agent",
                Set.of(CATEGORY),
                5,
                AgentAvailability.OFFLINE);

        Long ticketId = createTicket(
                "CIT-09 Offline agent");

        consumer.handleTicketCreated(
                validMessage(ticketId));

        assertUnassigned(ticketId);

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        offlineAgentId))
                .isZero();

        assertThat(assignmentHistoryRepository.count())
                .isZero();
    }

    // CIT-10
    @Test
    void shouldRespectExhaustedAgentCapacity() {

        Long agentId = createAvailableAgent(1);

        Long workloadTicketId = createTicket(
                "CIT-10 Existing workload");

        Long targetTicketId = createTicket(
                "CIT-10 Capacity exhausted");

        consumer.handleTicketCreated(
                validMessage(workloadTicketId));

        assertAssigned(
                workloadTicketId,
                agentId);

        consumer.handleTicketCreated(
                validMessage(targetTicketId));

        assertUnassigned(targetTicketId);

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        agentId))
                .isEqualTo(1L);

        assertThat(assignmentHistoryRepository.count())
                .isEqualTo(1L);
    }

    // CIT-11
    @Test
    void shouldRespectExistingIntelligentRoutingPriority() {

        var scenario = fixtures.createFallbackScenario();

        var candidates = intelligentRoutingService.rankCandidates(
                CATEGORY);

        assertThat(candidates)
                .extracting(
                        IntelligentRoutingService.RoutingCandidate::agentId)
                .containsExactly(
                        scenario.agentAId(),
                        scenario.agentBId());

        consumer.handleTicketCreated(
                validMessage(scenario.ticketAId()));

        assertAssigned(
                scenario.ticketAId(),
                scenario.agentAId());

        assertSingleAutomaticHistory(
                scenario.ticketAId(),
                scenario.agentAId());

        assertUnassigned(
                scenario.ticketBId());

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        scenario.agentBId()))
                .isZero();
    }

    // CIT-12
    @Test
    void shouldPropagateTicketNotFoundException() {

        Long nonexistentTicketId = Long.MAX_VALUE;

        assertThat(
                ticketRepository.existsById(
                        nonexistentTicketId))
                .isFalse();

        assertThatThrownBy(() -> consumer.handleTicketCreated(
                validMessage(nonexistentTicketId)))
                .isInstanceOfSatisfying(
                        ResponseStatusException.class,
                        exception -> {

                            assertThat(exception.getStatusCode())
                                    .isEqualTo(
                                            HttpStatus.NOT_FOUND);
                        });

        assertThat(assignmentHistoryRepository.count())
                .isZero();
    }

    // CIT-13
    @Test
    void shouldRejectNonAssignableTicket() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-13 Resolved ticket");

        transactionTemplate.executeWithoutResult(status -> {

            var ticket = ticketRepository
                    .findById(ticketId)
                    .orElseThrow();

            ticket.updateStatus(
                    TicketStatus.IN_PROGRESS);

            ticket.updateStatus(
                    TicketStatus.RESOLVED);

            ticketRepository.saveAndFlush(ticket);
        });

        assertThatThrownBy(() -> consumer.handleTicketCreated(
                validMessage(ticketId)))
                .isInstanceOfSatisfying(
                        ResponseStatusException.class,
                        exception -> {

                            assertThat(exception.getStatusCode())
                                    .isEqualTo(
                                            HttpStatus.CONFLICT);
                        });

        assertUnassigned(ticketId);

        transactionTemplate.executeWithoutResult(status -> {

            var ticket = ticketRepository
                    .findById(ticketId)
                    .orElseThrow();

            assertThat(ticket.getStatus())
                    .isEqualTo(TicketStatus.RESOLVED);
        });

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        agentId))
                .isZero();
    }

    // CIT-14
    @Test
    void shouldRejectMalformedJsonWithoutDatabaseChanges() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-14 Malformed JSON");

        assertRejectedWithoutAssignment(
                message("{ invalid-json"),
                ticketId,
                agentId);
    }

    // CIT-15
    @Test
    void shouldRejectUnsupportedSchemaWithoutDatabaseChanges() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-15 Unsupported schema");

        String originalJson = validJson(ticketId);

        String invalidJson = originalJson.replace(
                "\"schemaVersion\":1",
                "\"schemaVersion\":2");

        assertThat(invalidJson)
                .isNotEqualTo(originalJson);

        assertRejectedWithoutAssignment(
                message(invalidJson),
                ticketId,
                agentId);
    }

    // CIT-16
    @Test
    void shouldRejectUnexpectedEventTypeWithoutDatabaseChanges() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-16 Unexpected event type");

        String originalJson = validJson(ticketId);

        String invalidJson = originalJson.replace(
                "TICKET_CREATED",
                "TICKET_STATUS_CHANGED");

        assertThat(invalidJson)
                .isNotEqualTo(originalJson);

        assertRejectedWithoutAssignment(
                message(invalidJson),
                ticketId,
                agentId);
    }

    // CIT-17
    @Test
    void shouldRejectInvalidTicketIdWithoutDatabaseChanges() {

        Long agentId = createAvailableAgent(5);

        Long ticketId = createTicket(
                "CIT-17 Invalid ticket ID");

        String originalJson = validJson(ticketId);

        String invalidJson = originalJson.replace(
                "\"ticketId\":" + ticketId,
                "\"ticketId\":0");

        assertThat(invalidJson)
                .isNotEqualTo(originalJson);

        assertRejectedWithoutAssignment(
                message(invalidJson),
                ticketId,
                agentId);
    }

    // CIT-18
    @Test
    void shouldProcessMultipleEventsWithoutCapacityOverflow() {

        var scenario = fixtures.createFallbackScenario();

        Long ticketCId = fixtures.createUnassignedTicket(
                scenario.customerId(),
                "CIT-18 Ticket C",
                CATEGORY);

        Long ticketDId = fixtures.createUnassignedTicket(
                scenario.customerId(),
                "CIT-18 Ticket D",
                CATEGORY);

        List<Long> ticketIds = List.of(
                scenario.ticketAId(),
                scenario.ticketBId(),
                ticketCId,
                ticketDId);

        for (Long ticketId : ticketIds) {

            consumer.handleTicketCreated(
                    validMessage(ticketId));
        }

        assertAssigned(
                scenario.ticketAId(),
                scenario.agentAId());

        assertAssigned(
                scenario.ticketBId(),
                scenario.agentBId());

        assertAssigned(
                ticketCId,
                scenario.agentBId());

        assertUnassigned(ticketDId);

        assertSingleAutomaticHistory(
                scenario.ticketAId(),
                scenario.agentAId());

        assertSingleAutomaticHistory(
                scenario.ticketBId(),
                scenario.agentBId());

        assertSingleAutomaticHistory(
                ticketCId,
                scenario.agentBId());

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        scenario.agentAId()))
                .isEqualTo(1L);

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        scenario.agentBId()))
                .isEqualTo(2L);

        assertThat(ticketRepository.count())
                .isEqualTo(4L);

        assertThat(assignmentHistoryRepository.count())
                .isEqualTo(3L);
    }

    // =========================
    // Fixture helpers
    // =========================

    private Long createAvailableAgent(
            int capacity) {

        return fixtures.createAgent(
                "Available Consumer Agent",
                Set.of(CATEGORY),
                capacity,
                AgentAvailability.AVAILABLE);
    }

    private Long createTicket(
            String subject) {

        return fixtures.createUnassignedTicket(
                customerId,
                subject,
                CATEGORY);
    }

    // =========================
    // Message helpers
    // =========================

    private String validJson(
            Long ticketId) {

        EventEnvelope<TicketCreatedMessage> envelope = EventEnvelope.create(
                EventType.TICKET_CREATED,
                Instant.now(),
                new TicketCreatedMessage(ticketId));

        return objectMapper.writeValueAsString(envelope);
    }

    private Message validMessage(
            Long ticketId) {

        return message(validJson(ticketId));
    }

    private Message message(
            String json) {

        MessageProperties properties = new MessageProperties();

        properties.setContentType(
                MessageProperties.CONTENT_TYPE_JSON);

        properties.setContentEncoding("UTF-8");

        return new Message(
                json.getBytes(StandardCharsets.UTF_8),
                properties);
    }

    // =========================
    // Database assertion helpers
    // =========================

    private void assertAssigned(
            Long ticketId,
            Long expectedAgentId) {

        transactionTemplate.executeWithoutResult(status -> {

            var ticket = ticketRepository
                    .findById(ticketId)
                    .orElseThrow();

            assertThat(ticket.isAssigned())
                    .isTrue();

            assertThat(ticket.getAssignedAgent().getId())
                    .isEqualTo(expectedAgentId);

            assertThat(ticket.getAssignmentType())
                    .isEqualTo(AssignmentType.AUTOMATIC);

            assertThat(ticket.getAssignedAt())
                    .isNotNull();

            assertThat(ticket.getStatus())
                    .isEqualTo(TicketStatus.OPEN);
        });
    }

    private void assertUnassigned(
            Long ticketId) {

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

            assertThat(
                    assignmentHistoryRepository.countByTicket_Id(
                            ticketId))
                    .isZero();
        });
    }

    private void assertSingleAutomaticHistory(
            Long ticketId,
            Long expectedAgentId) {

        transactionTemplate.executeWithoutResult(status -> {

            var history = assignmentHistoryRepository
                    .findByTicket_IdOrderByCreatedAtDescIdDesc(
                            ticketId);

            assertThat(history)
                    .hasSize(1);

            var record = history.getFirst();

            assertThat(record.getId())
                    .isNotNull();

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

    private void assertRejectedWithoutAssignment(
            Message invalidMessage,
            Long ticketId,
            Long agentId) {

        long originalTicketCount = ticketRepository.count();

        assertUnassigned(ticketId);

        assertThatThrownBy(() -> consumer.handleTicketCreated(
                invalidMessage))
                .isInstanceOf(
                        AmqpRejectAndDontRequeueException.class);

        assertUnassigned(ticketId);

        assertThat(ticketRepository.count())
                .isEqualTo(originalTicketCount);

        assertThat(assignmentHistoryRepository.count())
                .isZero();

        assertThat(
                intelligentRoutingService.countActiveTickets(
                        agentId))
                .isZero();
    }

    // =========================
    // Duplicate delivery snapshot
    // =========================

    private AssignmentSnapshot captureAssignment(
            Long ticketId) {

        return transactionTemplate.execute(status -> {

            var ticket = ticketRepository
                    .findById(ticketId)
                    .orElseThrow();

            var history = assignmentHistoryRepository
                    .findByTicket_IdOrderByCreatedAtDescIdDesc(
                            ticketId);

            assertThat(ticket.isAssigned())
                    .isTrue();

            assertThat(history)
                    .hasSize(1);

            var record = history.getFirst();

            return new AssignmentSnapshot(
                    ticket.getAssignedAgent().getId(),
                    ticket.getAssignmentType(),
                    ticket.getAssignedAt(),
                    ticket.getUpdatedAt(),
                    ticket.getStatus(),
                    record.getId(),
                    record.getCreatedAt(),
                    history.size());
        });
    }

    private record AssignmentSnapshot(
            Long agentId,
            AssignmentType assignmentType,
            LocalDateTime assignedAt,
            LocalDateTime updatedAt,
            TicketStatus ticketStatus,
            Long historyId,
            LocalDateTime historyCreatedAt,
            int historyCount) {
    }
}
