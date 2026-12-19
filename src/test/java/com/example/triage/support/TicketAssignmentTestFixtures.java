
package com.example.triage.support;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;
import javax.sql.DataSource;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public class TicketAssignmentTestFixtures {

        private final UserRepository userRepository;

        private final AgentProfileRepository agentProfileRepository;

        private final TicketRepository ticketRepository;

        private final TicketAssignmentHistoryRepository assignmentHistoryRepository;

        private final PasswordEncoder passwordEncoder;

        private final TransactionTemplate transactionTemplate;
        private final TicketStatusHistoryRepository ticketStatusHistoryRepository;
        @Autowired
        private DataSource dataSource;

        public TicketAssignmentTestFixtures(
                        UserRepository userRepository,
                        AgentProfileRepository agentProfileRepository,
                        TicketRepository ticketRepository,
                        TicketAssignmentHistoryRepository assignmentHistoryRepository,
                        PasswordEncoder passwordEncoder,
                        PlatformTransactionManager transactionManager,
                        DataSource dataSource,
                        TicketStatusHistoryRepository ticketStatusHistoryRepository) {

                this.userRepository = userRepository;

                this.agentProfileRepository = agentProfileRepository;

                this.ticketRepository = ticketRepository;

                this.assignmentHistoryRepository = assignmentHistoryRepository;

                this.passwordEncoder = passwordEncoder;

                this.transactionTemplate = new TransactionTemplate(transactionManager);

                this.dataSource = Objects.requireNonNull(
                                dataSource,
                                "DataSource must not be null");
                this.ticketStatusHistoryRepository = ticketStatusHistoryRepository;
        };

        // CREATE CUSTOMER

        public Long createCustomer(String name) {

                return Objects.requireNonNull(
                                transactionTemplate.execute(status -> {

                                        User customer = new User(
                                                        name,
                                                        generateEmail(),
                                                        passwordEncoder.encode(
                                                                        "TestPassword123!"),
                                                        Role.CUSTOMER);

                                        return userRepository
                                                        .saveAndFlush(customer)
                                                        .getId();
                                }));
        }

        // CREATE ADMINISTRATOR

        public Long createAdministrator(String name) {

                return Objects.requireNonNull(
                                transactionTemplate.execute(status -> {

                                        User administrator = new User(
                                                        name,
                                                        generateEmail(),
                                                        passwordEncoder.encode(
                                                                        "TestPassword123!"),
                                                        Role.ADMIN);

                                        return userRepository
                                                        .saveAndFlush(administrator)
                                                        .getId();
                                }));
        }

        // CREATE AGENT

        public Long createAgent(
                        String name,
                        Set<TicketCategory> expertiseCategories,
                        int maxActiveTickets,
                        AgentAvailability availability) {

                return Objects.requireNonNull(
                                transactionTemplate.execute(status -> {

                                        User agentUser = new User(
                                                        name,
                                                        generateEmail(),
                                                        passwordEncoder.encode(
                                                                        "TestPassword123!"),
                                                        Role.AGENT);

                                        User savedUser = userRepository
                                                        .saveAndFlush(agentUser);

                                        AgentProfile agent = new AgentProfile(
                                                        savedUser,
                                                        expertiseCategories,
                                                        maxActiveTickets);

                                        agent.updateAvailability(availability);

                                        return agentProfileRepository
                                                        .saveAndFlush(agent)
                                                        .getId();
                                }));
        }

        // CREATE UNASSIGNED TICKET

        public Long createUnassignedTicket(
                        Long customerId,
                        String subject,
                        TicketCategory category) {

                return Objects.requireNonNull(
                                transactionTemplate.execute(status -> {

                                        User customer = userRepository
                                                        .findById(customerId)
                                                        .orElseThrow();

                                        Ticket ticket = new Ticket(
                                                        subject,
                                                        "Integration test fixture",
                                                        category,
                                                        customer);

                                        return ticketRepository
                                                        .saveAndFlush(ticket)
                                                        .getId();
                                }));
        }

        // CREATE STANDARD AF-02 SCENARIO

        public FallbackScenario createFallbackScenario() {

                Long customerId = createCustomer(
                                "Fallback Test Customer");

                Long agentAId = createAgent(
                                "Fallback Test Agent A",
                                Set.of(TicketCategory.TECHNICAL_SUPPORT),
                                1,
                                AgentAvailability.AVAILABLE);

                Long agentBId = createAgent(
                                "Fallback Test Agent B",
                                Set.of(TicketCategory.TECHNICAL_SUPPORT),
                                2,
                                AgentAvailability.AVAILABLE);

                Long ticketAId = createUnassignedTicket(
                                customerId,
                                "AF-02 - Ticket A",
                                TicketCategory.TECHNICAL_SUPPORT);

                Long ticketBId = createUnassignedTicket(
                                customerId,
                                "AF-02 - Ticket B",
                                TicketCategory.TECHNICAL_SUPPORT);

                return new FallbackScenario(
                                customerId,
                                agentAId,
                                agentBId,
                                ticketAId,
                                ticketBId);
        }

        // CLEAN TEST DATABASE

        public void cleanDatabase() {

                PostgreSQLIntegrationTestSupport
                                .verifyIsolatedDatabase(dataSource);

                transactionTemplate.executeWithoutResult(status -> {

                        assignmentHistoryRepository.deleteAll();
                        assignmentHistoryRepository.flush();

                        ticketStatusHistoryRepository.deleteAll();
                        ticketStatusHistoryRepository.flush();

                        ticketRepository.deleteAll();
                        ticketRepository.flush();

                        agentProfileRepository.deleteAll();
                        agentProfileRepository.flush();

                        userRepository.deleteAll();
                        userRepository.flush();
                });
        }

        // GENERATE UNIQUE TEST EMAIL

        private String generateEmail() {

                return "fixture-"
                                + UUID.randomUUID()
                                + "@example.test";
        }

        // FALLBACK SCENARIO DATA

        public record FallbackScenario(
                        Long customerId,
                        Long agentAId,
                        Long agentBId,
                        Long ticketAId,
                        Long ticketBId) {
        }
}
