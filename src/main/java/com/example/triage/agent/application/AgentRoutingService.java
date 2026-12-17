
package com.example.triage.agent.application;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.agent.infrastructure.AgentProfileRepository;
import com.example.triage.identity.domain.User;
import com.example.triage.ticket.domain.TicketCategory;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class AgentRoutingService {

    private final AgentProfileRepository agentProfileRepository;
    private final EntityManager entityManager;

    public List<AgentProfile> findRoutingCandidates(
            TicketCategory category) {
        Objects.requireNonNull(
                category,
                "Ticket category must not be null");

        return agentProfileRepository
                .findRoutingCandidates(
                        category,
                        AgentAvailability.AVAILABLE)
                .stream()
                .filter(agent -> isEligibleForAutomaticAssignment(
                        agent,
                        category))
                .toList();
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<AgentProfile> lockAgentForAssignment(
            Long agentId) {
        Objects.requireNonNull(
                agentId,
                "Agent profile ID must not be null");

        return agentProfileRepository
                .findByIdForUpdate(agentId)
                .map(agent -> {
                    entityManager.refresh(
                            agent,
                            LockModeType.PESSIMISTIC_WRITE);

                    entityManager.refresh(agent.getUser());

                    return agent;
                });
    }

    public boolean isEligibleForAutomaticAssignment(
            AgentProfile agent,
            TicketCategory category) {
        if (agent == null || category == null) {
            return false;
        }

        return hasEligibleAccount(agent)
                && agent.getAvailability() == AgentAvailability.AVAILABLE
                && agent.getExpertiseCategories()
                        .contains(category);
    }

    public boolean isEligibleForManualAssignment(
            AgentProfile agent) {
        return agent != null
                && hasEligibleAccount(agent);
    }

    private boolean hasEligibleAccount(
            AgentProfile agent) {
        User user = agent.getUser();

        return agent.getId() != null
                && user != null
                && user.isEnabled()
                && user.getRole() != null
                && "AGENT".equals(user.getRole().name());
    }
}
