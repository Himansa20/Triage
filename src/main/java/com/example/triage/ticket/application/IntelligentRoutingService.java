
package com.example.triage.ticket.application;

import com.example.triage.agent.application.AgentRoutingService;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.infrastructure.TicketRepository;

import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class IntelligentRoutingService {

        private static final List<TicketStatus> ACTIVE_STATUSES = TicketStatus.activeStatuses();

        private final AgentRoutingService agentRoutingService;
        private final TicketRepository ticketRepository;

        public List<RoutingCandidate> rankCandidates(
                        TicketCategory category) {
                Objects.requireNonNull(
                                category,
                                "Ticket category must not be null");

                List<AgentProfile> agents = agentRoutingService.findRoutingCandidates(category);

                if (agents.isEmpty()) {
                        return List.of();
                }

                List<Long> agentIds = agents.stream()
                                .map(AgentProfile::getId)
                                .toList();

                Map<Long, Long> workloads = ticketRepository
                                .countActiveTicketsByAgentIds(
                                                agentIds,
                                                ACTIVE_STATUSES)
                                .stream()
                                .collect(Collectors.toMap(
                                                TicketRepository.AgentWorkload::getAgentId,
                                                TicketRepository.AgentWorkload::getActiveTicketCount));

                return agents.stream()
                                .map(agent -> new RoutingCandidate(
                                                agent.getId(),
                                                workloads.getOrDefault(
                                                                agent.getId(),
                                                                0L),
                                                agent.getMaxActiveTickets()))
                                .filter(RoutingCandidate::hasCapacity)
                                .sorted(candidateComparator())
                                .toList();
        }

        public Optional<Long> findBestAgentId(
                        TicketCategory category) {
                return rankCandidates(category)
                                .stream()
                                .findFirst()
                                .map(RoutingCandidate::agentId);
        }

        public long countActiveTickets(Long agentId) {
                Objects.requireNonNull(
                                agentId,
                                "Agent profile ID must not be null");

                return ticketRepository
                                .countByAssignedAgent_IdAndStatusIn(
                                                agentId,
                                                ACTIVE_STATUSES);
        }

        public boolean hasRemainingCapacity(
                        AgentProfile agent) {
                if (agent == null
                                || agent.getId() == null
                                || agent.getMaxActiveTickets() <= 0) {
                        return false;
                }

                long activeTickets = countActiveTickets(agent.getId());

                return activeTickets < agent.getMaxActiveTickets();
        }

        private Comparator<RoutingCandidate> candidateComparator() {
                return (first, second) -> {

                        int utilizationComparison = Long.compare(
                                        first.activeTickets()
                                                        * second.maxActiveTickets(),

                                        second.activeTickets()
                                                        * first.maxActiveTickets());

                        if (utilizationComparison != 0) {
                                return utilizationComparison;
                        }

                        int workloadComparison = Long.compare(
                                        first.activeTickets(),
                                        second.activeTickets());

                        if (workloadComparison != 0) {
                                return workloadComparison;
                        }

                        return Long.compare(
                                        first.agentId(),
                                        second.agentId());
                };
        }

        public record RoutingCandidate(
                        Long agentId,
                        long activeTickets,
                        int maxActiveTickets) {

                public boolean hasCapacity() {
                        return maxActiveTickets > 0
                                        && activeTickets < maxActiveTickets;
                }

                public long remainingCapacity() {
                        return Math.max(
                                        0L,
                                        maxActiveTickets - activeTickets);
                }

                public double utilization() {
                        if (maxActiveTickets <= 0) {
                                return 100.0;
                        }

                        return (double) activeTickets
                                        / maxActiveTickets * 100.0;
                }
        }
}
