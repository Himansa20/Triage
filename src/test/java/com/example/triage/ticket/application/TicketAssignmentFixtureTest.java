
package com.example.triage.ticket.application;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;
import com.example.triage.support.TicketAssignmentTestFixtures;
import com.example.triage.support.TicketAssignmentTestFixtures.FallbackScenario;

import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;
import static org.assertj.core.api.Assertions.assertThat;

class TicketAssignmentFixtureTest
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
        private IntelligentRoutingService intelligentRoutingService;
        @Autowired
        private DataSource dataSource;
        private TicketAssignmentTestFixtures fixtures;
        @Autowired
        private TicketStatusHistoryRepository ticketStatusHistoryRepository;

        @BeforeEach
        void setUp() {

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

        @AfterEach
        void tearDown() {

                fixtures.cleanDatabase();
        }

        @Test
        void shouldCreateCompleteFallbackScenario() {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

                transactionTemplate.executeWithoutResult(status -> {

                        User customer = userRepository
                                        .findById(scenario.customerId())
                                        .orElseThrow();

                        AgentProfile agentA = agentProfileRepository
                                        .findById(scenario.agentAId())
                                        .orElseThrow();

                        AgentProfile agentB = agentProfileRepository
                                        .findById(scenario.agentBId())
                                        .orElseThrow();

                        Ticket ticketA = ticketRepository
                                        .findById(scenario.ticketAId())
                                        .orElseThrow();

                        Ticket ticketB = ticketRepository
                                        .findById(scenario.ticketBId())
                                        .orElseThrow();

                        // CUSTOMER VERIFICATION

                        assertThat(customer.getRole())
                                        .isEqualTo(Role.CUSTOMER);

                        assertThat(customer.isEnabled())
                                        .isTrue();

                        // AGENT VERIFICATION

                        assertAgent(agentA, 1);

                        assertAgent(agentB, 2);

                        assertThat(agentA.getId())
                                        .isLessThan(agentB.getId());

                        // TICKET VERIFICATION

                        assertUnassignedTicket(
                                        ticketA,
                                        scenario.customerId());

                        assertUnassignedTicket(
                                        ticketB,
                                        scenario.customerId());

                        assertThat(ticketA.getId())
                                        .isNotEqualTo(ticketB.getId());

                        // DATABASE COUNTS

                        assertThat(userRepository.count())
                                        .isEqualTo(3);

                        assertThat(agentProfileRepository.count())
                                        .isEqualTo(2);

                        assertThat(ticketRepository.count())
                                        .isEqualTo(2);

                        assertThat(assignmentHistoryRepository.count())
                                        .isZero();
                });
        }

        @Test
        void shouldRankAgentABeforeAgentB() {

                FallbackScenario scenario = fixtures.createFallbackScenario();

                var candidates = intelligentRoutingService
                                .rankCandidates(
                                                TicketCategory.TECHNICAL_SUPPORT);

                assertThat(candidates)
                                .hasSize(2);

                assertThat(candidates)
                                .extracting(
                                                IntelligentRoutingService.RoutingCandidate::agentId)
                                .containsExactly(
                                                scenario.agentAId(),
                                                scenario.agentBId());

                assertThat(candidates.get(0).activeTickets())
                                .isZero();

                assertThat(candidates.get(0).remainingCapacity())
                                .isEqualTo(1);

                assertThat(candidates.get(1).activeTickets())
                                .isZero();

                assertThat(candidates.get(1).remainingCapacity())
                                .isEqualTo(2);
        }

        @Test
        void shouldCleanAllFixtureData() {

                fixtures.createFallbackScenario();

                fixtures.cleanDatabase();

                assertThat(assignmentHistoryRepository.count())
                                .isZero();

                assertThat(ticketRepository.count())
                                .isZero();

                assertThat(agentProfileRepository.count())
                                .isZero();

                assertThat(userRepository.count())
                                .isZero();
        }

        private void assertAgent(
                        AgentProfile agent,
                        int expectedCapacity) {

                assertThat(agent.getUser().getRole())
                                .isEqualTo(Role.AGENT);

                assertThat(agent.getUser().isEnabled())
                                .isTrue();

                assertThat(agent.getAvailability())
                                .isEqualTo(AgentAvailability.AVAILABLE);

                assertThat(agent.getExpertiseCategories())
                                .containsExactly(
                                                TicketCategory.TECHNICAL_SUPPORT);

                assertThat(agent.getMaxActiveTickets())
                                .isEqualTo(expectedCapacity);
        }

        private void assertUnassignedTicket(
                        Ticket ticket,
                        Long customerId) {

                assertThat(ticket.getCustomer().getId())
                                .isEqualTo(customerId);

                assertThat(ticket.getCategory())
                                .isEqualTo(
                                                TicketCategory.TECHNICAL_SUPPORT);

                assertThat(ticket.getStatus())
                                .isEqualTo(TicketStatus.OPEN);

                assertThat(ticket.isAssigned())
                                .isFalse();

                assertThat(ticket.getAssignedAgent())
                                .isNull();

                assertThat(ticket.getAssignmentType())
                                .isNull();

                assertThat(ticket.getAssignedAt())
                                .isNull();

                assertThat(ticket.getVersion())
                                .isZero();
        }
}
