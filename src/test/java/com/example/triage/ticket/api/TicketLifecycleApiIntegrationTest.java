
package com.example.triage.ticket.api;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;
import com.example.triage.identity.infrastructure.JwtService;

import com.example.triage.support.TicketAssignmentTestFixtures;

import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.application.TicketAssignmentService;
import com.example.triage.ticket.api.dto.AssignTicketRequest;
import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;

import org.junit.jupiter.api.AfterEach;
import com.example.triage.ticket.domain.TicketStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import org.springframework.test.web.servlet.ResultActions;
import org.springframework.http.MediaType;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.JsonNode;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Set;
import java.util.Map;
import com.example.triage.ticket.application.IntelligentRoutingService;
import com.example.triage.ticket.application.event.TicketStatusChangedEvent;

import org.springframework.test.context.event.ApplicationEvents;
import org.springframework.test.context.event.RecordApplicationEvents;

import java.util.List;
import static com.example.triage.ticket.domain.TicketStatus.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

@AutoConfigureMockMvc
@RecordApplicationEvents
class TicketLifecycleApiIntegrationTest
        extends PostgreSQLIntegrationTestSupport {

    @Autowired
    private MockMvc mockMvc;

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
    private TicketAssignmentService ticketAssignmentService;

    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private IntelligentRoutingService intelligentRoutingService;

    @Autowired
    private ApplicationEvents applicationEvents;
    @Value("${app.jwt.secret}")
    private String jwtSecret;

    private static final String TEST_PASSWORD = "TestPassword123!";

    private TicketAssignmentTestFixtures fixtures;

    private User administrator;
    private User customer;
    private User agent;
    private User otherAgent;

    private Long agentId;
    private Long otherAgentId;
    private Long ticketId;

    @Autowired
    private DataSource dataSource;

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
                "Lifecycle API Administrator");

        Long customerId = fixtures.createCustomer(
                "Lifecycle API Customer");

        agentId = fixtures.createAgent(
                "Lifecycle API Agent",
                Set.of(TicketCategory.TECHNICAL_SUPPORT),
                5,
                AgentAvailability.AVAILABLE);

        otherAgentId = fixtures.createAgent(
                "Lifecycle API Other Agent",
                Set.of(TicketCategory.TECHNICAL_SUPPORT),
                5,
                AgentAvailability.AVAILABLE);

        administrator = userRepository
                .findById(administratorId)
                .orElseThrow();

        customer = userRepository
                .findById(customerId)
                .orElseThrow();

        agent = getAgentUser(agentId);

        otherAgent = getAgentUser(otherAgentId);

        ticketId = fixtures.createUnassignedTicket(
                customerId,
                "Lifecycle API integration ticket",
                TicketCategory.TECHNICAL_SUPPORT);
    }

    @AfterEach
    void tearDown() {

        if (fixtures != null) {

            fixtures.cleanDatabase();
        }
    }

    private User getAgentUser(Long profileId) {

        return new TransactionTemplate(transactionManager)
                .execute(status -> {

                    var profile = agentProfileRepository
                            .findById(profileId)
                            .orElseThrow();

                    return userRepository
                            .findById(profile.getUser().getId())
                            .orElseThrow();
                });
    }

    private String login(User user) throws Exception {

        String requestBody = objectMapper.writeValueAsString(
                Map.of(
                        "email", user.getEmail(),
                        "password", TEST_PASSWORD));

        String responseBody = mockMvc.perform(
                post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accessToken").isNotEmpty())
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andExpect(jsonPath("$.userId")
                        .value(user.getId().intValue()))
                .andExpect(jsonPath("$.email")
                        .value(user.getEmail()))
                .andExpect(jsonPath("$.role")
                        .value(user.getRole().name()))
                .andReturn()
                .getResponse()
                .getContentAsString();

        return objectMapper
                .readTree(responseBody)
                .get("accessToken")
                .asText();
    }

    private ResultActions requestStatusHistory(
            String endpoint,
            String token) throws Exception {

        return mockMvc.perform(
                get(endpoint)
                        .header(
                                "Authorization",
                                "Bearer " + token)
                        .accept(MediaType.APPLICATION_JSON));
    }

    private void assertAgentWorkload(
            Long profileId,
            long expectedWorkload) {

        assertThat(intelligentRoutingService
                .countActiveTickets(profileId))
                .isEqualTo(expectedWorkload);
    }

    private List<TicketStatusChangedEvent> getLifecycleEvents() {

        return applicationEvents
                .stream(TicketStatusChangedEvent.class)
                .toList();
    }

    private void fillPrimaryAgentCapacity() {

        assertAgentWorkload(agentId, 0);

        for (int i = 1; i <= 5; i++) {

            Long additionalTicketId = fixtures.createUnassignedTicket(
                    customer.getId(),
                    "Capacity integration ticket " + i,
                    TicketCategory.TECHNICAL_SUPPORT);

            ticketAssignmentService.assignManually(
                    additionalTicketId,
                    new AssignTicketRequest(
                            agentId,
                            "Fill agent capacity"),
                    administrator);
        }

        assertAgentWorkload(agentId, 5);
    }

    private JsonNode getStatusHistoryThroughApi(
            String token) throws Exception {

        String responseBody = requestStatusHistory(
                adminHistoryEndpoint(),
                token)
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(
                        MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$").isArray())
                .andReturn()
                .getResponse()
                .getContentAsString();

        return objectMapper.readTree(responseBody);
    }

    private void assertHistoryEntry(
            JsonNode entry,
            TicketStatus previousStatus,
            TicketStatus newStatus,
            User performedBy,
            String reason) {

        assertThat(entry.get("id").asLong())
                .isPositive();

        assertThat(entry.get("ticketId").asLong())
                .isEqualTo(ticketId);

        assertThat(entry.get("previousStatus").asText())
                .isEqualTo(previousStatus.name());

        assertThat(entry.get("newStatus").asText())
                .isEqualTo(newStatus.name());

        assertThat(entry.get("performedByUserId").asLong())
                .isEqualTo(performedBy.getId());

        assertThat(entry.get("performedByName").asText())
                .isEqualTo(performedBy.getName());

        assertThat(entry.get("reason").asText())
                .isEqualTo(reason);

        assertThat(entry.get("createdAt").asText())
                .isNotBlank();

        assertThat(LocalDateTime.parse(
                entry.get("createdAt").asText()))
                .isNotNull();
    }

    @Test
    void shouldCountPendingTicketTowardsCapacityThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(agent);
        String endpoint = agentStatusEndpoint();

        assertAgentWorkload(agentId, 1);

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        assertAgentWorkload(agentId, 1);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, PENDING);

        assertAgentWorkload(agentId, 1);

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .isActive())
                .isTrue();

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(2);
    }

    @Test
    void shouldReleaseAgentCapacityWhenResolvedThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(agent);

        assertAgentWorkload(agentId, 1);

        resolveTicketThroughApi(
                agentStatusEndpoint(),
                token);

        assertAgentWorkload(agentId, 0);

        var ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(ticket.getStatus())
                .isEqualTo(RESOLVED);

        assertThat(ticket.isActive()).isFalse();

        assertThat(ticket.isAssigned()).isTrue();

        assertThat(ticket.getAssignedAgent().getId())
                .isEqualTo(agentId);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldPreserveReleasedCapacityWhenClosedThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        resolveTicketThroughApi(endpoint, token);

        assertAgentWorkload(agentId, 0);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, CLOSED);

        assertAgentWorkload(agentId, 0);

        var ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(ticket.isTerminal()).isTrue();

        assertThat(ticket.isAssigned()).isTrue();

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(3);
    }

    @Test
    void shouldConsumeCapacityWhenReopenedThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        resolveTicketThroughApi(endpoint, token);

        assertAgentWorkload(agentId, 0);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, IN_PROGRESS);

        assertAgentWorkload(agentId, 1);

        var ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(ticket.getStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(ticket.getAssignedAgent().getId())
                .isEqualTo(agentId);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(3);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldRejectReopeningForDisabledAssignedAgentThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(administrator);

        resolveTicketThroughApi(
                adminStatusEndpoint(),
                token);

        disableUser(agent.getId());

        assertThat(userRepository
                .findById(agent.getId())
                .orElseThrow()
                .isEnabled())
                .isFalse();

        int eventCountBefore = getLifecycleEvents().size();

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                token,
                """
                        {
                            "status": "IN_PROGRESS",
                            "reason": "Attempt reopening for disabled agent"
                        }
                        """,
                409,
                "Conflict");

        assertAgentWorkload(agentId, 0);

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(RESOLVED);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(2);

        assertThat(getLifecycleEvents())
                .hasSize(eventCountBefore);
    }

    @Test
    void shouldPublishCorrectLifecycleEventFromHttpRequest()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(agent);

        String reason = "HTTP lifecycle event verification";

        assertThat(getLifecycleEvents()).isEmpty();

        updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                reason)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.changed").value(true));

        List<TicketStatusChangedEvent> events = getLifecycleEvents();

        assertThat(events).hasSize(1);

        TicketStatusChangedEvent event = events.get(0);

        var ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        var history = statusHistoryRepository
                .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                        ticketId)
                .orElseThrow();

        assertThat(event.ticketId())
                .isEqualTo(ticketId);

        assertThat(event.ticketNumber())
                .isEqualTo(ticket.getTicketNumber());

        assertThat(event.previousStatus())
                .isEqualTo(OPEN);

        assertThat(event.newStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(event.performedByUserId())
                .isEqualTo(agent.getId());

        assertThat(event.assignedAgentId())
                .isEqualTo(agentId);

        assertThat(event.statusHistoryId())
                .isEqualTo(history.getId());

        assertThat(event.reason())
                .isEqualTo(reason)
                .isEqualTo(history.getReason());

        assertThat(event.occurredAt())
                .isCloseTo(
                        history.getCreatedAt(),
                        org.assertj.core.api.Assertions.within(
                                1,
                                ChronoUnit.MICROS));

        assertThat(ticket.getStatus())
                .isEqualTo(IN_PROGRESS);
    }

    @Test
    void shouldPublishOrderedEventsForCompleteHttpLifecycle()
            throws Exception {

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, PENDING);

        assertSuccessfulTransition(
                endpoint, token,
                PENDING, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, CLOSED);

        List<TicketStatusChangedEvent> events = getLifecycleEvents();

        assertThat(events).hasSize(7);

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
                .extracting(
                        TicketStatusChangedEvent::previousStatus)
                .containsExactly(
                        OPEN,
                        IN_PROGRESS,
                        PENDING,
                        IN_PROGRESS,
                        RESOLVED,
                        IN_PROGRESS,
                        RESOLVED);

        assertThat(events)
                .extracting(
                        TicketStatusChangedEvent::statusHistoryId)
                .doesNotHaveDuplicates();

        var persistedHistory = statusHistoryRepository
                .findByTicket_IdOrderByCreatedAtDescIdDesc(
                        ticketId);

        assertThat(events)
                .extracting(
                        TicketStatusChangedEvent::statusHistoryId)
                .containsExactlyInAnyOrderElementsOf(
                        persistedHistory.stream()
                                .map(history -> history.getId())
                                .toList());

        assertThat(events).allSatisfy(event -> {

            assertThat(event.ticketId())
                    .isEqualTo(ticketId);

            assertThat(event.performedByUserId())
                    .isEqualTo(administrator.getId());

            assertThat(event.assignedAgentId())
                    .isNull();

            assertThat(event.reason())
                    .isEqualTo(
                            "Lifecycle transition to "
                                    + event.newStatus().name());
        });

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(7);
    }

    @Test
    void shouldNotPublishEventForSameStatusHttpRequest()
            throws Exception {

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        assertSameStatusRequest(
                endpoint, token, OPEN);

        assertThat(getLifecycleEvents()).isEmpty();

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        List<TicketStatusChangedEvent> eventsBefore = getLifecycleEvents();

        assertThat(eventsBefore).hasSize(1);

        assertSameStatusRequest(
                endpoint, token, IN_PROGRESS);

        assertThat(getLifecycleEvents())
                .containsExactlyElementsOf(eventsBefore);
    }

    @Test
    void shouldNotPublishEventForInvalidHttpTransition()
            throws Exception {

        String token = login(administrator);

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                token,
                """
                        {
                            "status": "CLOSED",
                            "reason": "Invalid direct closure"
                        }
                        """,
                409,
                "Conflict");

        assertThat(getLifecycleEvents()).isEmpty();

        assertTicketRemainsOpen();
    }

    @Test
    void shouldNotPublishEventForUnauthorizedHttpRequest()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(otherAgent);

        assertRejectedStatusRequest(
                agentStatusEndpoint(),
                token,
                """
                        {
                            "status": "IN_PROGRESS",
                            "reason": "Unauthorized lifecycle operation"
                        }
                        """,
                403,
                "Forbidden");

        assertThat(getLifecycleEvents()).isEmpty();

        assertTicketRemainsOpen();
    }

    @Test
    void shouldNotPublishEventForInvalidHttpPayload()
            throws Exception {

        String token = login(administrator);

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                token,
                """
                        {
                            "status": "IN_PROGRESS",
                            "reason": "   "
                        }
                        """,
                400,
                "Bad Request");

        assertThat(getLifecycleEvents()).isEmpty();

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectReopeningWhenAgentCapacityIsFullThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(administrator);

        resolveTicketThroughApi(
                adminStatusEndpoint(),
                token);

        fillPrimaryAgentCapacity();

        int eventCountBefore = getLifecycleEvents().size();

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                token,
                """
                        {
                            "status": "IN_PROGRESS",
                            "reason": "Attempt reopening with full capacity"
                        }
                        """,
                409,
                "Conflict");

        assertAgentWorkload(agentId, 5);

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(RESOLVED);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(2);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);

        assertThat(getLifecycleEvents())
                .hasSize(eventCountBefore);
    }

    @Test
    void shouldReturnEmptyHistoryForNewTicket()
            throws Exception {

        String token = login(administrator);

        requestStatusHistory(
                adminHistoryEndpoint(),
                token)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$").isArray())
                .andExpect(jsonPath("$.length()").value(0));

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isZero();

        assertTicketRemainsOpen();
    }

    @Test
    void shouldReturnCompleteSingleStatusHistoryRecord()
            throws Exception {

        String token = login(administrator);

        String reason = "Started ticket investigation";

        updateStatus(
                adminStatusEndpoint(),
                token,
                "IN_PROGRESS",
                reason)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.changed").value(true));

        JsonNode history = getStatusHistoryThroughApi(token);

        assertThat(history.size()).isEqualTo(1);

        JsonNode entry = history.get(0);

        assertHistoryEntry(
                entry,
                OPEN,
                IN_PROGRESS,
                administrator,
                reason);

        var persistedHistory = statusHistoryRepository
                .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                        ticketId)
                .orElseThrow();

        assertThat(entry.get("id").asLong())
                .isEqualTo(persistedHistory.getId());

        assertThat(LocalDateTime.parse(
                entry.get("createdAt").asText()))
                .isCloseTo(
                        persistedHistory.getCreatedAt(),
                        org.assertj.core.api.Assertions.within(
                                1,
                                ChronoUnit.MICROS));

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldReturnCompleteLifecycleHistoryInDescendingOrder()
            throws Exception {

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, PENDING);

        assertSuccessfulTransition(
                endpoint, token,
                PENDING, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, CLOSED);

        JsonNode history = getStatusHistoryThroughApi(token);

        assertThat(history.size()).isEqualTo(7);

        TicketStatus[] expectedPreviousStatuses = {
                RESOLVED,
                IN_PROGRESS,
                RESOLVED,
                IN_PROGRESS,
                PENDING,
                IN_PROGRESS,
                OPEN
        };

        TicketStatus[] expectedNewStatuses = {
                CLOSED,
                RESOLVED,
                IN_PROGRESS,
                RESOLVED,
                IN_PROGRESS,
                PENDING,
                IN_PROGRESS
        };

        Set<Long> historyIds = new java.util.HashSet<>();

        for (int i = 0; i < history.size(); i++) {

            JsonNode entry = history.get(i);

            assertHistoryEntry(
                    entry,
                    expectedPreviousStatuses[i],
                    expectedNewStatuses[i],
                    administrator,
                    "Lifecycle transition to "
                            + expectedNewStatuses[i].name());

            assertThat(historyIds.add(
                    entry.get("id").asLong()))
                    .isTrue();

            if (i > 0) {

                JsonNode newerEntry = history.get(i - 1);

                LocalDateTime newerTimestamp = LocalDateTime.parse(
                        newerEntry.get("createdAt").asText());

                LocalDateTime currentTimestamp = LocalDateTime.parse(
                        entry.get("createdAt").asText());

                assertThat(newerTimestamp)
                        .isAfterOrEqualTo(currentTimestamp);

                if (newerTimestamp.equals(currentTimestamp)) {

                    assertThat(newerEntry.get("id").asLong())
                            .isGreaterThan(
                                    entry.get("id").asLong());
                }
            }
        }

        assertThat(historyIds).hasSize(7);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(7);
    }

    @Test
    void shouldReturnCorrectActorInformationForMixedWorkflow()
            throws Exception {

        assignTicketToPrimaryAgent();

        String adminToken = login(administrator);
        String agentToken = login(agent);

        updateStatus(
                adminStatusEndpoint(),
                adminToken,
                "IN_PROGRESS",
                "Administrator started investigation")
                .andExpect(status().isOk());

        updateStatus(
                agentStatusEndpoint(),
                agentToken,
                "PENDING",
                "   Waiting for customer information   ")
                .andExpect(status().isOk());

        updateStatus(
                agentStatusEndpoint(),
                agentToken,
                "IN_PROGRESS",
                "Customer information received")
                .andExpect(status().isOk());

        updateStatus(
                agentStatusEndpoint(),
                agentToken,
                "RESOLVED",
                "Agent resolved the issue")
                .andExpect(status().isOk());

        updateStatus(
                adminStatusEndpoint(),
                adminToken,
                "CLOSED",
                "Administrator confirmed closure")
                .andExpect(status().isOk());

        JsonNode history = getStatusHistoryThroughApi(adminToken);

        assertThat(history.size()).isEqualTo(5);

        assertHistoryEntry(
                history.get(0),
                RESOLVED,
                CLOSED,
                administrator,
                "Administrator confirmed closure");

        assertHistoryEntry(
                history.get(1),
                IN_PROGRESS,
                RESOLVED,
                agent,
                "Agent resolved the issue");

        assertHistoryEntry(
                history.get(2),
                PENDING,
                IN_PROGRESS,
                agent,
                "Customer information received");

        assertHistoryEntry(
                history.get(3),
                IN_PROGRESS,
                PENDING,
                agent,
                "Waiting for customer information");

        assertHistoryEntry(
                history.get(4),
                OPEN,
                IN_PROGRESS,
                administrator,
                "Administrator started investigation");

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(5);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldExcludeSameStatusRequestsFromHistory()
            throws Exception {

        String token = login(administrator);

        assertSameStatusRequest(
                adminStatusEndpoint(),
                token,
                OPEN);

        assertThat(getStatusHistoryThroughApi(token).size())
                .isZero();

        assertSuccessfulTransition(
                adminStatusEndpoint(),
                token,
                OPEN,
                IN_PROGRESS);

        JsonNode historyBefore = getStatusHistoryThroughApi(token);

        assertSameStatusRequest(
                adminStatusEndpoint(),
                token,
                IN_PROGRESS);

        JsonNode historyAfter = getStatusHistoryThroughApi(token);

        assertThat(historyBefore.size()).isEqualTo(1);

        assertThat(historyAfter)
                .isEqualTo(historyBefore);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldExcludeRejectedTransitionsFromHistory()
            throws Exception {

        String token = login(administrator);

        assertSuccessfulTransition(
                adminStatusEndpoint(),
                token,
                OPEN,
                IN_PROGRESS);

        JsonNode historyBefore = getStatusHistoryThroughApi(token);

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                token,
                """
                        {
                            "status": "CLOSED",
                            "reason": "Invalid direct closure"
                        }
                        """,
                409,
                "Conflict");

        JsonNode historyAfter = getStatusHistoryThroughApi(token);

        assertThat(historyBefore.size()).isEqualTo(1);

        assertThat(historyAfter)
                .isEqualTo(historyBefore);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldIsolateStatusHistoryBetweenDifferentTickets()
            throws Exception {

        String token = login(administrator);

        Long secondTicketId = fixtures.createUnassignedTicket(
                customer.getId(),
                "Second history isolation ticket",
                TicketCategory.TECHNICAL_SUPPORT);

        String secondStatusEndpoint = "/api/admin/tickets/"
                + secondTicketId
                + "/status";

        String secondHistoryEndpoint = "/api/admin/tickets/"
                + secondTicketId
                + "/status-history";

        updateStatus(
                adminStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "First ticket investigation")
                .andExpect(status().isOk());

        updateStatus(
                secondStatusEndpoint,
                token,
                "IN_PROGRESS",
                "Second ticket investigation")
                .andExpect(status().isOk());

        updateStatus(
                secondStatusEndpoint,
                token,
                "RESOLVED",
                "Second ticket resolved")
                .andExpect(status().isOk());

        requestStatusHistory(
                adminHistoryEndpoint(),
                token)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].ticketId")
                        .value(ticketId.intValue()))
                .andExpect(jsonPath("$[0].reason")
                        .value("First ticket investigation"));

        requestStatusHistory(
                secondHistoryEndpoint,
                token)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].ticketId")
                        .value(secondTicketId.intValue()))
                .andExpect(jsonPath("$[1].ticketId")
                        .value(secondTicketId.intValue()))
                .andExpect(jsonPath("$[0].newStatus")
                        .value("RESOLVED"))
                .andExpect(jsonPath("$[1].newStatus")
                        .value("IN_PROGRESS"));

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);

        assertThat(statusHistoryRepository
                .countByTicket_Id(secondTicketId))
                .isEqualTo(2);
    }

    @Test
    void shouldReturnNotFoundForNonexistentTicketHistory()
            throws Exception {

        Long nonexistentTicketId = Long.MAX_VALUE;

        assertThat(ticketRepository
                .existsById(nonexistentTicketId))
                .isFalse();

        String endpoint = "/api/admin/tickets/"
                + nonexistentTicketId
                + "/status-history";

        assertErrorResponse(
                requestStatusHistory(
                        endpoint,
                        login(administrator)),
                404,
                "Not Found",
                endpoint);

        assertTicketRemainsOpen();

        assertThat(statusHistoryRepository
                .countByTicket_Id(nonexistentTicketId))
                .isZero();
    }

    @Test
    void shouldRejectAssignedAgentAccessingStatusHistory()
            throws Exception {

        assignTicketToPrimaryAgent();

        String agentToken = login(agent);
        String adminToken = login(administrator);

        assertSuccessfulTransition(
                agentStatusEndpoint(),
                agentToken,
                OPEN,
                IN_PROGRESS);

        JsonNode historyBefore = getStatusHistoryThroughApi(adminToken);

        assertErrorResponse(
                requestStatusHistory(
                        adminHistoryEndpoint(),
                        agentToken),
                403,
                "Forbidden",
                adminHistoryEndpoint());

        assertThat(historyBefore.size()).isEqualTo(1);

        assertThat(getStatusHistoryThroughApi(adminToken))
                .isEqualTo(historyBefore);
    }

    @Test
    void shouldRejectCustomerAccessingStatusHistory()
            throws Exception {

        String adminToken = login(administrator);
        String customerToken = login(customer);

        assertSuccessfulTransition(
                adminStatusEndpoint(),
                adminToken,
                OPEN,
                IN_PROGRESS);

        JsonNode historyBefore = getStatusHistoryThroughApi(adminToken);

        assertErrorResponse(
                requestStatusHistory(
                        adminHistoryEndpoint(),
                        customerToken),
                403,
                "Forbidden",
                adminHistoryEndpoint());

        assertThat(historyBefore.size()).isEqualTo(1);

        assertThat(getStatusHistoryThroughApi(adminToken))
                .isEqualTo(historyBefore);
    }

    private void assertSuccessfulTransition(
            String endpoint,
            String token,
            TicketStatus previousStatus,
            TicketStatus targetStatus) throws Exception {

        long historyCountBefore = statusHistoryRepository.countByTicket_Id(ticketId);

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(previousStatus);

        updateStatus(
                endpoint,
                token,
                targetStatus.name(),
                "Lifecycle transition to " + targetStatus.name())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ticketId")
                        .value(ticketId.intValue()))
                .andExpect(jsonPath("$.previousStatus")
                        .value(previousStatus.name()))
                .andExpect(jsonPath("$.status")
                        .value(targetStatus.name()))
                .andExpect(jsonPath("$.changed").value(true))
                .andExpect(jsonPath("$.updatedAt").isNotEmpty())
                .andExpect(jsonPath("$.message")
                        .value("Ticket status updated successfully"));

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(targetStatus);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(historyCountBefore + 1);
    }

    private void resolveTicketThroughApi(
            String endpoint,
            String token) throws Exception {

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);
    }

    private void closeTicketThroughApi(
            String endpoint,
            String token) throws Exception {

        resolveTicketThroughApi(endpoint, token);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, CLOSED);
    }

    private void assertSameStatusRequest(
            String endpoint,
            String token,
            TicketStatus currentStatus) throws Exception {

        var before = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        long historyCountBefore = statusHistoryRepository.countByTicket_Id(ticketId);

        long assignmentHistoryBefore = assignmentHistoryRepository.countByTicket_Id(ticketId);

        assertThat(before.getStatus())
                .isEqualTo(currentStatus);

        updateStatus(
                endpoint,
                token,
                currentStatus.name(),
                "Repeated status request")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ticketId")
                        .value(ticketId.intValue()))
                .andExpect(jsonPath("$.previousStatus")
                        .value(currentStatus.name()))
                .andExpect(jsonPath("$.status")
                        .value(currentStatus.name()))
                .andExpect(jsonPath("$.changed").value(false))
                .andExpect(jsonPath("$.message")
                        .value("Ticket already has the requested status"));

        var after = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(after.getStatus())
                .isEqualTo(before.getStatus());

        assertThat(after.getVersion())
                .isEqualTo(before.getVersion());

        assertThat(after.getUpdatedAt())
                .isEqualTo(before.getUpdatedAt());

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(historyCountBefore);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(assignmentHistoryBefore);
    }

    @Test
    void shouldCompleteAdministratorTicketLifecycleThroughApi()
            throws Exception {

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, PENDING);

        assertSuccessfulTransition(
                endpoint, token,
                PENDING, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, CLOSED);

        var ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(ticket.getStatus())
                .isEqualTo(CLOSED);

        assertThat(ticket.isAssigned()).isFalse();

        assertThat(ticket.isTerminal()).isTrue();

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(7);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isZero();
    }

    @Test
    void shouldCompleteAssignedAgentTicketLifecycleThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(agent);
        String endpoint = agentStatusEndpoint();

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, PENDING);

        assertSuccessfulTransition(
                endpoint, token,
                PENDING, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, CLOSED);

        var ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(ticket.getStatus())
                .isEqualTo(CLOSED);

        assertThat(ticket.isAssigned()).isTrue();

        assertThat(ticket.getAssignedAgent().getId())
                .isEqualTo(agentId);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(7);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldSupportCombinedAdministratorAndAgentWorkflow()
            throws Exception {

        assignTicketToPrimaryAgent();

        String adminToken = login(administrator);
        String agentToken = login(agent);

        assertSuccessfulTransition(
                adminStatusEndpoint(),
                adminToken,
                OPEN, IN_PROGRESS);

        assertSuccessfulTransition(
                agentStatusEndpoint(),
                agentToken,
                IN_PROGRESS, PENDING);

        assertSuccessfulTransition(
                agentStatusEndpoint(),
                agentToken,
                PENDING, IN_PROGRESS);

        assertSuccessfulTransition(
                agentStatusEndpoint(),
                agentToken,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                adminStatusEndpoint(),
                adminToken,
                RESOLVED, CLOSED);

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(CLOSED);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(5);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldReopenResolvedTicketThroughApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        resolveTicketThroughApi(endpoint, token);

        var before = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(before.getStatus())
                .isEqualTo(RESOLVED);

        assertThat(before.isActive()).isFalse();

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, IN_PROGRESS);

        var after = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(after.getStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(after.isActive()).isTrue();

        assertThat(after.getAssignedAgent().getId())
                .isEqualTo(agentId);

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
    void shouldHandleSameStatusRequestsWithoutSideEffects()
            throws Exception {

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        assertSameStatusRequest(
                endpoint, token, OPEN);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isZero();

        assertSuccessfulTransition(
                endpoint, token,
                OPEN, IN_PROGRESS);

        assertSameStatusRequest(
                endpoint, token, IN_PROGRESS);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldAllowClosedTicketSameStatusRequest()
            throws Exception {

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        closeTicketThroughApi(endpoint, token);

        assertSameStatusRequest(
                endpoint, token, CLOSED);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(3);
    }

    @Test
    void shouldRejectReopeningClosedTicketThroughApi()
            throws Exception {

        String token = login(administrator);
        String endpoint = adminStatusEndpoint();

        closeTicketThroughApi(endpoint, token);

        var before = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        updateStatus(
                endpoint,
                token,
                "IN_PROGRESS",
                "Attempt to reopen closed ticket")
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409))
                .andExpect(jsonPath("$.error").value("Conflict"))
                .andExpect(jsonPath("$.message").value(
                        "Invalid ticket status transition from "
                                + "CLOSED to IN_PROGRESS"))
                .andExpect(jsonPath("$.path").value(endpoint));

        var after = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(after.getStatus())
                .isEqualTo(CLOSED);

        assertThat(after.getVersion())
                .isEqualTo(before.getVersion());

        assertThat(after.getUpdatedAt())
                .isEqualTo(before.getUpdatedAt());

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(3);
    }

    @Test
    void shouldPreserveAssignmentMetadataThroughoutLifecycle()
            throws Exception {

        assignTicketToPrimaryAgent();

        var before = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        String token = login(agent);
        String endpoint = agentStatusEndpoint();

        resolveTicketThroughApi(endpoint, token);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, IN_PROGRESS);

        assertSuccessfulTransition(
                endpoint, token,
                IN_PROGRESS, RESOLVED);

        assertSuccessfulTransition(
                endpoint, token,
                RESOLVED, CLOSED);

        var after = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(after.isAssigned()).isTrue();

        assertThat(after.getAssignedAgent().getId())
                .isEqualTo(before.getAssignedAgent().getId())
                .isEqualTo(agentId);

        assertThat(after.getAssignedAt())
                .isEqualTo(before.getAssignedAt());

        assertThat(after.getAssignmentType())
                .isEqualTo(before.getAssignmentType());

        assertThat(after.getTicketNumber())
                .isEqualTo(before.getTicketNumber());

        assertThat(after.getCategory())
                .isEqualTo(before.getCategory());

        assertThat(after.getStatus())
                .isEqualTo(CLOSED);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(5);

        assertThat(assignmentHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldReturnCompleteStatusUpdateResponseContract()
            throws Exception {

        assignTicketToPrimaryAgent();

        var before = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        String token = login(agent);

        String responseBody = updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Response contract verification")
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(
                        MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.ticketId")
                        .value(ticketId.intValue()))
                .andExpect(jsonPath("$.ticketNumber")
                        .value(before.getTicketNumber()))
                .andExpect(jsonPath("$.previousStatus")
                        .value("OPEN"))
                .andExpect(jsonPath("$.status")
                        .value("IN_PROGRESS"))
                .andExpect(jsonPath("$.assignedAgentId")
                        .value(agentId.intValue()))
                .andExpect(jsonPath("$.changed").value(true))
                .andExpect(jsonPath("$.updatedAt").isNotEmpty())
                .andExpect(jsonPath("$.message")
                        .value("Ticket status updated successfully"))
                .andReturn()
                .getResponse()
                .getContentAsString();

        var response = objectMapper.readTree(responseBody);

        var responseUpdatedAt = java.time.LocalDateTime.parse(
                response.get("updatedAt").asText());

        var persistedTicket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(responseUpdatedAt)
                .isCloseTo(
                        persistedTicket.getUpdatedAt(),
                        org.assertj.core.api.Assertions.within(
                                1,
                                java.time.temporal.ChronoUnit.MICROS));

        assertThat(persistedTicket.getStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    private ResultActions updateStatusWithRawBody(
            String endpoint,
            String token,
            String requestBody) throws Exception {

        return mockMvc.perform(
                patch(endpoint)
                        .header(
                                "Authorization",
                                "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody));
    }

    private void assertErrorResponse(
            ResultActions result,
            int expectedStatus,
            String expectedError,
            String expectedPath) throws Exception {

        result
                .andExpect(status().is(expectedStatus))
                .andExpect(content().contentTypeCompatibleWith(
                        MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.status")
                        .value(expectedStatus))
                .andExpect(jsonPath("$.error")
                        .value(expectedError))
                .andExpect(jsonPath("$.message").isNotEmpty())
                .andExpect(jsonPath("$.timestamp").isNotEmpty())
                .andExpect(jsonPath("$.path")
                        .value(expectedPath));
    }

    private void assertRejectedStatusRequest(
            String endpoint,
            String token,
            String requestBody,
            int expectedStatus,
            String expectedError) throws Exception {

        var before = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        long statusHistoryBefore = statusHistoryRepository.countByTicket_Id(ticketId);

        long assignmentHistoryBefore = assignmentHistoryRepository.countByTicket_Id(ticketId);

        ResultActions result = updateStatusWithRawBody(
                endpoint,
                token,
                requestBody);

        assertErrorResponse(
                result,
                expectedStatus,
                expectedError,
                endpoint);

        var after = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(after.getStatus())
                .isEqualTo(before.getStatus());

        assertThat(after.getVersion())
                .isEqualTo(before.getVersion());

        assertThat(after.getUpdatedAt())
                .isEqualTo(before.getUpdatedAt());

        assertThat(after.isAssigned())
                .isEqualTo(before.isAssigned());

        if (before.isAssigned()) {

            assertThat(after.getAssignedAgent().getId())
                    .isEqualTo(before.getAssignedAgent().getId());
        }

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
    }

    @Test
    void shouldRejectMissingStatus() throws Exception {

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                """
                        {
                            "reason": "Missing status verification"
                        }
                        """,
                400,
                "Bad Request");
    }

    @Test
    void shouldRejectNullStatus() throws Exception {

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                """
                        {
                            "status": null,
                            "reason": "Null status verification"
                        }
                        """,
                400,
                "Bad Request");
    }

    @Test
    void shouldRejectMissingReason() throws Exception {

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                """
                        {
                            "status": "IN_PROGRESS"
                        }
                        """,
                400,
                "Bad Request");
    }

    @Test
    void shouldRejectBlankReason() throws Exception {

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                """
                        {
                            "status": "IN_PROGRESS",
                            "reason": "    "
                        }
                        """,
                400,
                "Bad Request");
    }

    @Test
    void shouldRejectReasonExceedingMaximumLength()
            throws Exception {

        String requestBody = objectMapper.writeValueAsString(
                Map.of(
                        "status", "IN_PROGRESS",
                        "reason", "A".repeat(501)));

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                requestBody,
                400,
                "Bad Request");
    }

    @Test
    void shouldRejectInvalidStatusEnum() throws Exception {

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                """
                        {
                            "status": "UNKNOWN_STATUS",
                            "reason": "Invalid enum verification"
                        }
                        """,
                400,
                "Bad Request");
    }

    @Test
    void shouldRejectMalformedJson() throws Exception {

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                """
                        {
                            "status": "IN_PROGRESS",
                            "reason":
                        """,
                400,
                "Bad Request");
    }

    @Test
    void shouldRejectMissingRequestBody() throws Exception {

        assertRejectedStatusRequest(
                adminStatusEndpoint(),
                login(administrator),
                "",
                400,
                "Bad Request");
    }

    @Test
    void shouldAcceptReasonAtMaximumAllowedLength()
            throws Exception {

        String reason = "A".repeat(500);

        updateStatus(
                adminStatusEndpoint(),
                login(administrator),
                "IN_PROGRESS",
                reason)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status")
                        .value("IN_PROGRESS"))
                .andExpect(jsonPath("$.changed").value(true));

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);

        var history = statusHistoryRepository
                .findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
                        ticketId)
                .orElseThrow();

        assertThat(history.getReason())
                .hasSize(500)
                .isEqualTo(reason);
    }

    @Test
    void shouldReturnNotFoundForNonexistentTicket()
            throws Exception {

        Long nonexistentTicketId = Long.MAX_VALUE;

        assertThat(ticketRepository
                .existsById(nonexistentTicketId))
                .isFalse();

        String endpoint = "/api/admin/tickets/"
                + nonexistentTicketId
                + "/status";

        assertRejectedStatusRequest(
                endpoint,
                login(administrator),
                """
                        {
                            "status": "IN_PROGRESS",
                            "reason": "Nonexistent ticket verification"
                        }
                        """,
                404,
                "Not Found");

        assertTicketRemainsOpen();

        assertThat(statusHistoryRepository
                .countByTicket_Id(nonexistentTicketId))
                .isZero();
    }

    @Test
    void shouldReturnConflictForInvalidLifecycleTransition()
            throws Exception {

        assignTicketToPrimaryAgent();

        assertRejectedStatusRequest(
                agentStatusEndpoint(),
                login(agent),
                """
                        {
                            "status": "RESOLVED",
                            "reason": "Invalid direct resolution"
                        }
                        """,
                409,
                "Conflict");
    }

    @Test
    void shouldRejectUnauthorizedSameStatusRequest()
            throws Exception {

        assignTicketToPrimaryAgent();

        assertRejectedStatusRequest(
                agentStatusEndpoint(),
                login(otherAgent),
                """
                        {
                            "status": "OPEN",
                            "reason": "Unauthorized same-status request"
                        }
                        """,
                403,
                "Forbidden");
    }

    private ResultActions updateStatus(
            String endpoint,
            String token,
            String targetStatus,
            String reason) throws Exception {

        String requestBody = objectMapper.writeValueAsString(
                Map.of(
                        "status", targetStatus,
                        "reason", reason));

        return mockMvc.perform(
                patch(endpoint)
                        .header(
                                "Authorization",
                                "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestBody));
    }

    private String adminStatusEndpoint() {

        return "/api/admin/tickets/"
                + ticketId
                + "/status";
    }

    private String agentStatusEndpoint() {

        return "/api/agents/me/tickets/"
                + ticketId
                + "/status";
    }

    private String adminHistoryEndpoint() {

        return "/api/admin/tickets/"
                + ticketId
                + "/status-history";
    }

    private void assignTicketToPrimaryAgent() {

        ticketAssignmentService.assignManually(
                ticketId,
                new AssignTicketRequest(
                        agentId,
                        "HTTP integration test assignment"),
                administrator);
    }

    private void assertTicketRemainsOpen() {

        var ticket = ticketRepository
                .findById(ticketId)
                .orElseThrow();

        assertThat(ticket.getStatus())
                .isEqualTo(OPEN);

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
    void shouldAuthenticateAdministratorThroughLoginApi()
            throws Exception {

        String token = login(administrator);

        assertThat(token).isNotBlank();
    }

    @Test
    void shouldAuthenticateAgentThroughLoginApi()
            throws Exception {

        String token = login(agent);

        assertThat(token).isNotBlank();
    }

    @Test
    void shouldAllowAdministratorToUpdateTicketStatus()
            throws Exception {

        String token = login(administrator);

        updateStatus(
                adminStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Administrator started investigation")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ticketId")
                        .value(ticketId.intValue()))
                .andExpect(jsonPath("$.previousStatus")
                        .value("OPEN"))
                .andExpect(jsonPath("$.status")
                        .value("IN_PROGRESS"))
                .andExpect(jsonPath("$.changed").value(true));

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldAllowAgentToUpdateOwnAssignedTicket()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(agent);

        updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Assigned agent started investigation")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.ticketId")
                        .value(ticketId.intValue()))
                .andExpect(jsonPath("$.assignedAgentId")
                        .value(agentId.intValue()))
                .andExpect(jsonPath("$.previousStatus")
                        .value("OPEN"))
                .andExpect(jsonPath("$.status")
                        .value("IN_PROGRESS"))
                .andExpect(jsonPath("$.changed").value(true));

        assertThat(ticketRepository
                .findById(ticketId)
                .orElseThrow()
                .getStatus())
                .isEqualTo(IN_PROGRESS);

        assertThat(statusHistoryRepository
                .countByTicket_Id(ticketId))
                .isEqualTo(1);
    }

    @Test
    void shouldRejectCustomerAccessingAdminStatusApi()
            throws Exception {

        String token = login(customer);

        updateStatus(
                adminStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Unauthorized customer update")
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectCustomerAccessingAgentStatusApi()
            throws Exception {

        String token = login(customer);

        updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Unauthorized customer update")
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectAgentAccessingAdminStatusApi()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(agent);

        updateStatus(
                adminStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Unauthorized admin endpoint access")
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectAdministratorAccessingAgentStatusApi()
            throws Exception {

        String token = login(administrator);

        updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Unauthorized agent endpoint access")
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectAgentUpdatingAnotherAgentsTicket()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(otherAgent);

        updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Unauthorized ownership update")
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectAgentUpdatingUnassignedTicket()
            throws Exception {

        String token = login(agent);

        updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Unauthorized unassigned ticket update")
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectExpiredJwt()
            throws Exception {

        JwtService expiredJwtService = new JwtService(jwtSecret, -60_000L);

        String expiredToken = expiredJwtService.generateToken(
                administrator.getId(),
                administrator.getEmail(),
                administrator.getRole().name());

        updateStatus(
                adminStatusEndpoint(),
                expiredToken,
                "IN_PROGRESS",
                "Expired token verification")
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(
                        "WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.status").value(401));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectPreviouslyIssuedJwtForDisabledAgent()
            throws Exception {

        assignTicketToPrimaryAgent();

        String token = login(agent);

        disableUser(agent.getId());

        assertThat(userRepository
                .findById(agent.getId())
                .orElseThrow()
                .isEnabled())
                .isFalse();

        updateStatus(
                agentStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Disabled account verification")
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldRejectPreviouslyIssuedJwtForDeletedAccount()
            throws Exception {

        Long temporaryAdminId = fixtures.createAdministrator(
                "Temporary JWT Test Administrator");

        User temporaryAdmin = userRepository
                .findById(temporaryAdminId)
                .orElseThrow();

        String token = login(temporaryAdmin);

        new TransactionTemplate(transactionManager)
                .executeWithoutResult(status -> {

                    userRepository.deleteById(temporaryAdminId);

                    userRepository.flush();
                });

        assertThat(userRepository
                .existsById(temporaryAdminId))
                .isFalse();

        updateStatus(
                adminStatusEndpoint(),
                token,
                "IN_PROGRESS",
                "Deleted account verification")
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));

        assertTicketRemainsOpen();
    }

    @Test
    void shouldInitializeHttpIntegrationTesting() {

        assertThat(mockMvc).isNotNull();

        assertThat(dataSource).isNotNull();
    }

    @Test
    void shouldRejectUnauthenticatedAdminStatusUpdate()
            throws Exception {

        mockMvc.perform(
                patch("/api/admin/tickets/1/status")
                        .contentType("application/json")
                        .content("""
                                {
                                    "status": "IN_PROGRESS",
                                    "reason": "HTTP security verification"
                                }
                                """))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(
                        "WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.error")
                        .value("Unauthorized"))
                .andExpect(jsonPath("$.path")
                        .value("/api/admin/tickets/1/status"));
    }

    @Test
    void shouldRejectInvalidJwt()
            throws Exception {

        mockMvc.perform(
                patch("/api/admin/tickets/1/status")
                        .header(
                                "Authorization",
                                "Bearer invalid-test-token")
                        .contentType("application/json")
                        .content("""
                                {
                                    "status": "IN_PROGRESS",
                                    "reason": "Invalid JWT verification"
                                }
                                """))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));
    }

    @Test
    void shouldRejectUnauthenticatedAgentStatusUpdate()
            throws Exception {

        mockMvc.perform(
                patch("/api/agents/me/tickets/1/status")
                        .contentType("application/json")
                        .content("""
                                {
                                    "status": "IN_PROGRESS",
                                    "reason": "Agent security verification"
                                }
                                """))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));
    }

    @Test
    void shouldRejectUnauthenticatedStatusHistoryRequest()
            throws Exception {

        mockMvc.perform(
                org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get(
                        "/api/admin/tickets/1/status-history"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));
    }
}
