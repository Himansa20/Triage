
package com.example.triage.ticket.application;

import com.example.triage.agent.application.AgentRoutingService;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.identity.domain.User;
import org.springframework.transaction.annotation.Propagation;
import com.example.triage.ticket.api.dto.AssignTicketRequest;
import com.example.triage.ticket.api.dto.UnassignTicketRequest;
import com.example.triage.ticket.api.dto.TicketAssignmentResponse;
import com.example.triage.ticket.api.dto.AssignmentHistoryResponse;

import com.example.triage.ticket.domain.AssignmentAction;
import com.example.triage.ticket.domain.AssignmentType;
import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketAssignmentHistory;

import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketAssignmentHistoryRepository;

import jakarta.persistence.EntityManager;

import lombok.RequiredArgsConstructor;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class TicketAssignmentService {

        private final TicketRepository ticketRepository;

        private final TicketAssignmentHistoryRepository ticketAssignmentHistoryRepository;

        private final AgentRoutingService agentRoutingService;

        private final IntelligentRoutingService intelligentRoutingService;

        private final EntityManager entityManager;

        private final PlatformTransactionManager transactionManager;

        // AUTOMATIC ASSIGNMENT

        // AUTOMATIC ASSIGNMENT

        @Transactional(propagation = Propagation.NOT_SUPPORTED)
        public TicketAssignmentResponse autoAssign(
                        Long ticketId,
                        User performedBy) {

                if (performedBy != null) {
                        validateAdministrator(performedBy);
                }

                TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

                transactionTemplate.setPropagationBehavior(
                                Propagation.REQUIRES_NEW.value());

                RoutingPlan routingPlan = Objects.requireNonNull(
                                transactionTemplate.execute(transaction -> {

                                        Ticket ticket = getLockedTicket(ticketId);

                                        if (ticket.isAssigned()) {
                                                return new RoutingPlan(
                                                                List.of(),
                                                                toAssignmentResponse(
                                                                                ticket,
                                                                                false,
                                                                                "Ticket is already assigned"));
                                        }

                                        validateAssignableTicket(ticket);

                                        List<Long> candidateIds = intelligentRoutingService
                                                        .rankCandidates(ticket.getCategory())
                                                        .stream()
                                                        .map(IntelligentRoutingService.RoutingCandidate::agentId)
                                                        .toList();

                                        if (candidateIds.isEmpty()) {
                                                return new RoutingPlan(
                                                                List.of(),
                                                                toAssignmentResponse(
                                                                                ticket,
                                                                                false,
                                                                                "No eligible agent available"));
                                        }

                                        return new RoutingPlan(
                                                        candidateIds,
                                                        null);
                                }));

                if (routingPlan.immediateResponse() != null) {
                        return routingPlan.immediateResponse();
                }

                for (Long candidateId : routingPlan.candidateIds()) {

                        CandidateAttempt attempt = Objects.requireNonNull(
                                        transactionTemplate.execute(transaction -> tryAutomaticAssignment(
                                                        ticketId,
                                                        candidateId,
                                                        performedBy)));

                        if (!attempt.tryNextCandidate()) {
                                return attempt.response();
                        }
                }

                return Objects.requireNonNull(
                                transactionTemplate.execute(transaction -> {

                                        Ticket ticket = getLockedTicket(ticketId);

                                        if (ticket.isAssigned()) {
                                                return toAssignmentResponse(
                                                                ticket,
                                                                false,
                                                                "Ticket is already assigned");
                                        }

                                        validateAssignableTicket(ticket);

                                        return toAssignmentResponse(
                                                        ticket,
                                                        false,
                                                        "No eligible agent with remaining capacity available");
                                }));
        }

        private CandidateAttempt tryAutomaticAssignment(
                        Long ticketId,
                        Long candidateId,
                        User performedBy) {

                Ticket ticket = getLockedTicket(ticketId);

                // Prevent duplicate assignment.
                if (ticket.isAssigned()) {

                        return new CandidateAttempt(
                                        false,
                                        toAssignmentResponse(
                                                        ticket,
                                                        false,
                                                        "Ticket is already assigned"));
                }

                // Revalidate ticket status for every attempt.
                validateAssignableTicket(ticket);

                Optional<AgentProfile> lockedAgent = agentRoutingService.lockAgentForAssignment(
                                candidateId);

                // Candidate no longer exists.
                if (lockedAgent.isEmpty()) {
                        return new CandidateAttempt(true, null);
                }

                AgentProfile agent = lockedAgent.get();

                // Revalidate eligibility after locking.
                if (!agentRoutingService
                                .isEligibleForAutomaticAssignment(
                                                agent,
                                                ticket.getCategory())) {

                        return new CandidateAttempt(true, null);
                }

                // Revalidate capacity after locking.
                if (!intelligentRoutingService
                                .hasRemainingCapacity(agent)) {

                        return new CandidateAttempt(true, null);
                }

                // Perform successful assignment.
                ticket.assignAgent(
                                agent,
                                AssignmentType.AUTOMATIC);

                saveHistory(
                                ticket,
                                null,
                                agent,
                                AssignmentAction.ASSIGNED,
                                AssignmentType.AUTOMATIC,
                                performedBy,
                                "Agent selected based on expertise and workload");

                ticketRepository.save(ticket);

                return new CandidateAttempt(
                                false,
                                toAssignmentResponse(
                                                ticket,
                                                true,
                                                "Ticket automatically assigned"));
        }

        // MANUAL ASSIGNMENT / REASSIGNMENT

        @Transactional
        public TicketAssignmentResponse assignManually(
                        Long ticketId,
                        AssignTicketRequest request,
                        User performedBy) {
                validateAdministrator(performedBy);

                if (request == null
                                || request.agentId() == null
                                || request.agentId() <= 0) {

                        throw new ResponseStatusException(
                                        HttpStatus.BAD_REQUEST,
                                        "A valid agent profile ID is required");
                }

                String reason = validateReason(request.reason());

                Ticket ticket = getLockedTicket(ticketId);

                validateAssignableTicket(ticket);

                AgentProfile previousAgent = ticket.getAssignedAgent();

                if (previousAgent != null
                                && Objects.equals(
                                                previousAgent.getId(),
                                                request.agentId())) {

                        return toAssignmentResponse(
                                        ticket,
                                        false,
                                        "Ticket is already assigned to this agent");
                }

                AgentProfile newAgent = agentRoutingService
                                .lockAgentForAssignment(
                                                request.agentId())
                                .orElseThrow(() -> new ResponseStatusException(
                                                HttpStatus.NOT_FOUND,
                                                "Agent profile not found"));

                if (!agentRoutingService
                                .isEligibleForManualAssignment(newAgent)) {

                        throw new ResponseStatusException(
                                        HttpStatus.CONFLICT,
                                        "Agent account is disabled or ineligible");
                }

                if (!intelligentRoutingService
                                .hasRemainingCapacity(newAgent)) {

                        throw new ResponseStatusException(
                                        HttpStatus.CONFLICT,
                                        "Agent has reached maximum active ticket capacity");
                }

                AssignmentAction action = previousAgent == null
                                ? AssignmentAction.ASSIGNED
                                : AssignmentAction.REASSIGNED;

                ticket.assignAgent(
                                newAgent,
                                AssignmentType.MANUAL);

                saveHistory(
                                ticket,
                                previousAgent,
                                newAgent,
                                action,
                                AssignmentType.MANUAL,
                                performedBy,
                                reason);

                ticketRepository.save(ticket);

                String message = action == AssignmentAction.ASSIGNED
                                ? "Ticket assigned successfully"
                                : "Ticket reassigned successfully";

                return toAssignmentResponse(
                                ticket,
                                true,
                                message);
        }

        // MANUAL UNASSIGNMENT

        @Transactional
        public TicketAssignmentResponse unassign(
                        Long ticketId,
                        UnassignTicketRequest request,
                        User performedBy) {
                validateAdministrator(performedBy);

                if (request == null) {
                        throw new ResponseStatusException(
                                        HttpStatus.BAD_REQUEST,
                                        "Unassignment request is required");
                }

                String reason = validateReason(request.reason());

                Ticket ticket = getLockedTicket(ticketId);

                validateAssignableTicket(ticket);

                AgentProfile previousAgent = ticket.getAssignedAgent();

                if (previousAgent == null) {
                        return toAssignmentResponse(
                                        ticket,
                                        false,
                                        "Ticket is already unassigned");
                }

                ticket.unassignAgent();

                saveHistory(
                                ticket,
                                previousAgent,
                                null,
                                AssignmentAction.UNASSIGNED,
                                AssignmentType.MANUAL,
                                performedBy,
                                reason);

                ticketRepository.save(ticket);

                return toAssignmentResponse(
                                ticket,
                                true,
                                "Ticket unassigned successfully");
        }

        // ASSIGNMENT HISTORY

        public List<AssignmentHistoryResponse> getAssignmentHistory(
                        Long ticketId,
                        User performedBy) {
                validateAdministrator(performedBy);

                if (!ticketRepository.existsById(ticketId)) {
                        throw new ResponseStatusException(
                                        HttpStatus.NOT_FOUND,
                                        "Ticket not found");
                }

                return ticketAssignmentHistoryRepository
                                .findByTicket_IdOrderByCreatedAtDescIdDesc(
                                                ticketId)
                                .stream()
                                .map(this::toHistoryResponse)
                                .toList();
        }

        // TICKET LOCKING

        private Ticket getLockedTicket(Long ticketId) {

                if (ticketId == null || ticketId <= 0) {
                        throw new ResponseStatusException(
                                        HttpStatus.BAD_REQUEST,
                                        "A valid ticket ID is required");
                }

                Ticket ticket = ticketRepository
                                .findByIdForUpdate(ticketId)
                                .orElseThrow(() -> new ResponseStatusException(
                                                HttpStatus.NOT_FOUND,
                                                "Ticket not found"));

                entityManager.refresh(ticket);

                return ticket;
        }

        // VALIDATION

        private void validateAssignableTicket(Ticket ticket) {

                if (!ticket.isAssignable()) {
                        throw new ResponseStatusException(
                                        HttpStatus.CONFLICT,
                                        "Only OPEN or IN_PROGRESS tickets can be assigned");
                }
        }

        private void validateAdministrator(User user) {

                if (user == null
                                || user.getId() == null
                                || !user.isEnabled()
                                || user.getRole() == null
                                || !"ADMIN".equals(user.getRole().name())) {

                        throw new ResponseStatusException(
                                        HttpStatus.FORBIDDEN,
                                        "Administrator access is required");
                }
        }

        private String validateReason(String reason) {

                if (reason == null || reason.isBlank()) {
                        throw new ResponseStatusException(
                                        HttpStatus.BAD_REQUEST,
                                        "Assignment reason is required");
                }

                if (reason.length() > 500) {
                        throw new ResponseStatusException(
                                        HttpStatus.BAD_REQUEST,
                                        "Assignment reason must not exceed 500 characters");
                }

                return reason.trim();
        }

        // HISTORY PERSISTENCE

        private void saveHistory(
                        Ticket ticket,
                        AgentProfile previousAgent,
                        AgentProfile newAgent,
                        AssignmentAction action,
                        AssignmentType assignmentType,
                        User performedBy,
                        String reason) {
                TicketAssignmentHistory history = new TicketAssignmentHistory(
                                ticket,
                                previousAgent,
                                newAgent,
                                action,
                                assignmentType,
                                performedBy,
                                reason);

                ticketAssignmentHistoryRepository.save(history);
        }

        // RESPONSE MAPPING

        private TicketAssignmentResponse toAssignmentResponse(
                        Ticket ticket,
                        boolean changed,
                        String message) {
                AgentProfile agent = ticket.getAssignedAgent();

                return new TicketAssignmentResponse(
                                ticket.getId(),
                                ticket.getTicketNumber(),
                                ticket.getCategory(),
                                ticket.getStatus(),
                                ticket.isAssigned(),
                                getAgentId(agent),
                                getAgentName(agent),
                                ticket.getAssignmentType(),
                                ticket.getAssignedAt(),
                                ticket.getUpdatedAt(),
                                changed,
                                message);
        }

        private AssignmentHistoryResponse toHistoryResponse(
                        TicketAssignmentHistory history) {
                AgentProfile previousAgent = history.getPreviousAgent();

                AgentProfile newAgent = history.getNewAgent();

                User performedBy = history.getPerformedBy();

                return new AssignmentHistoryResponse(
                                history.getId(),
                                history.getTicket().getId(),
                                getAgentId(previousAgent),
                                getAgentName(previousAgent),
                                getAgentId(newAgent),
                                getAgentName(newAgent),
                                history.getAction(),
                                history.getAssignmentType(),
                                performedBy == null
                                                ? null
                                                : performedBy.getId(),
                                performedBy == null
                                                ? null
                                                : performedBy.getName(),
                                history.getReason(),
                                history.getCreatedAt());
        }

        private Long getAgentId(AgentProfile agent) {
                return agent == null
                                ? null
                                : agent.getId();
        }

        private String getAgentName(AgentProfile agent) {
                return agent == null
                                ? null
                                : agent.getUser().getName();
        }

        // INTERNAL ROUTING RESULTS

        private record RoutingPlan(
                        List<Long> candidateIds,
                        TicketAssignmentResponse immediateResponse) {
        }

        private record CandidateAttempt(
                        boolean tryNextCandidate,
                        TicketAssignmentResponse response) {
        }

}
