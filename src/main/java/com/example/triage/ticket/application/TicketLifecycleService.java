
package com.example.triage.ticket.application;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.ticket.api.dto.StatusHistoryResponse;
import com.example.triage.ticket.api.dto.TicketStatusUpdateResponse;
import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;
import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketLifecycleConflictException;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.domain.TicketStatusHistory;
import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.infrastructure.TicketStatusHistoryRepository;
import com.example.triage.shared.exception.ResourceNotFoundException;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import lombok.RequiredArgsConstructor;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.agent.application.AgentRoutingService;
import java.util.List;
import java.util.Objects;
import com.example.triage.ticket.application.event.TicketStatusChangedEvent;
import org.springframework.context.ApplicationEventPublisher;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class TicketLifecycleService {

        private final ApplicationEventPublisher eventPublisher;
        private final TicketRepository ticketRepository;
        private final TicketStatusHistoryRepository ticketStatusHistoryRepository;

        private final EntityManager entityManager;
        private final AgentRoutingService agentRoutingService;

        private final IntelligentRoutingService intelligentRoutingService;

        @Transactional
        public TicketStatusUpdateResponse updateStatus(
                        Long ticketId,
                        UpdateTicketStatusRequest request,
                        User performedBy) {

                User actor = getCurrentActor(performedBy);

                validateActor(actor);
                validateRequest(request);

                Ticket ticket = getLockedTicket(ticketId);

                validateTicketAccess(ticket, actor);

                TicketStatus previousStatus = ticket.getStatus();
                TicketStatus targetStatus = request.status();

                if (previousStatus == targetStatus) {

                        return toResponse(
                                        ticket,
                                        previousStatus,
                                        false,
                                        "Ticket already has the requested status");
                }

                validateTransition(previousStatus, targetStatus);

                if (!previousStatus.isActive()
                                && targetStatus.isActive()) {

                        validateCapacityForReopening(ticket);
                }

                ticket.updateStatus(targetStatus);

                TicketStatusHistory history = new TicketStatusHistory(
                                ticket,
                                previousStatus,
                                targetStatus,
                                actor,
                                request.reason());

                ticketRepository.save(ticket);

                TicketStatusHistory savedHistory = ticketStatusHistoryRepository.save(history);

                publishStatusChangedEvent(
                                ticket,
                                savedHistory);

                return toResponse(
                                ticket,
                                previousStatus,
                                true,
                                "Ticket status updated successfully");
        }

        private void publishStatusChangedEvent(
                        Ticket ticket,
                        TicketStatusHistory history) {

                Long assignedAgentId = ticket.isAssigned()
                                ? ticket.getAssignedAgent().getId()
                                : null;

                TicketStatusChangedEvent event = new TicketStatusChangedEvent(
                                ticket.getId(),
                                ticket.getTicketNumber(),
                                history.getPreviousStatus(),
                                history.getNewStatus(),
                                history.getPerformedBy().getId(),
                                assignedAgentId,
                                history.getId(),
                                history.getReason(),
                                history.getCreatedAt());

                eventPublisher.publishEvent(event);
        }

        private void validateCapacityForReopening(Ticket ticket) {

                // An unassigned ticket does not consume agent capacity.
                if (!ticket.isAssigned()) {
                        return;
                }

                Long assignedAgentId = ticket.getAssignedAgent().getId();

                AgentProfile agent = agentRoutingService
                                .lockAgentForAssignment(assignedAgentId)
                                .orElseThrow(() -> new TicketLifecycleConflictException(
                                                "Assigned agent is no longer available"));

                User agentUser = agent.getUser();

                if (!agentUser.isEnabled()
                                || agentUser.getRole() != Role.AGENT) {

                        throw new TicketLifecycleConflictException(
                                        "Assigned agent is not eligible for reopening");
                }

                if (!intelligentRoutingService
                                .hasRemainingCapacity(agent)) {

                        throw new TicketLifecycleConflictException(
                                        "Assigned agent has reached maximum active ticket capacity");
                }
        }

        public List<StatusHistoryResponse> getStatusHistory(
                        Long ticketId,
                        User performedBy) {

                User actor = getCurrentActor(performedBy);

                validateActor(actor);

                if (actor.getRole() != Role.ADMIN) {

                        throw new AccessDeniedException(
                                        "Only administrators can access status history");
                }

                if (!ticketRepository.existsById(ticketId)) {
                        throw new ResourceNotFoundException(
                                        "Ticket not found: " + ticketId);
                }

                return ticketStatusHistoryRepository
                                .findByTicket_IdOrderByCreatedAtDescIdDesc(
                                                ticketId)
                                .stream()
                                .map(this::toHistoryResponse)
                                .toList();
        }

        private Ticket getLockedTicket(Long ticketId) {

                Ticket ticket = ticketRepository
                                .findByIdForUpdate(ticketId)
                                .orElseThrow(() -> new ResourceNotFoundException(
                                                "Ticket not found: " + ticketId));

                entityManager.refresh(
                                ticket,
                                LockModeType.PESSIMISTIC_WRITE);

                return ticket;
        }

        private User getCurrentActor(User performedBy) {

                if (performedBy == null
                                || performedBy.getId() == null) {

                        throw new AccessDeniedException(
                                        "Authenticated user is required");
                }

                User actor = entityManager.find(
                                User.class,
                                performedBy.getId());

                if (actor == null) {

                        throw new AccessDeniedException(
                                        "Authenticated user no longer exists");
                }

                entityManager.refresh(actor);

                return actor;
        }

        private void validateActor(User actor) {

                if (!actor.isEnabled()) {

                        throw new AccessDeniedException(
                                        "User account is disabled");
                }

                if (actor.getRole() != Role.ADMIN
                                && actor.getRole() != Role.AGENT) {

                        throw new AccessDeniedException(
                                        "User cannot manage ticket status");
                }
        }

        private void validateTicketAccess(
                        Ticket ticket,
                        User actor) {

                if (actor.getRole() == Role.ADMIN) {
                        return;
                }

                if (!ticket.isAssigned()) {

                        throw new AccessDeniedException(
                                        "Ticket is not assigned to this agent");
                }

                Long assignedAgentUserId = ticket
                                .getAssignedAgent()
                                .getUser()
                                .getId();

                if (!Objects.equals(
                                assignedAgentUserId,
                                actor.getId())) {

                        throw new AccessDeniedException(
                                        "Ticket is not assigned to this agent");
                }
        }

        private void validateRequest(
                        UpdateTicketStatusRequest request) {

                if (request == null || request.status() == null) {

                        throw new IllegalArgumentException(
                                        "Ticket status is required");
                }

                if (request.reason() == null
                                || request.reason().isBlank()) {

                        throw new IllegalArgumentException(
                                        "Status change reason is required");
                }

                if (request.reason().length() > 500) {

                        throw new IllegalArgumentException(
                                        "Reason must not exceed 500 characters");
                }
        }

        private void validateTransition(
                        TicketStatus previousStatus,
                        TicketStatus targetStatus) {

                if (!previousStatus.canTransitionTo(targetStatus)) {

                        throw new TicketLifecycleConflictException(
                                        "Invalid ticket status transition from "
                                                        + previousStatus
                                                        + " to "
                                                        + targetStatus);
                }
        }

        private TicketStatusUpdateResponse toResponse(
                        Ticket ticket,
                        TicketStatus previousStatus,
                        boolean changed,
                        String message) {

                Long assignedAgentId = ticket.isAssigned()
                                ? ticket.getAssignedAgent().getId()
                                : null;

                return new TicketStatusUpdateResponse(
                                ticket.getId(),
                                ticket.getTicketNumber(),
                                previousStatus,
                                ticket.getStatus(),
                                assignedAgentId,
                                changed,
                                ticket.getUpdatedAt(),
                                message);
        }

        private StatusHistoryResponse toHistoryResponse(
                        TicketStatusHistory history) {

                return new StatusHistoryResponse(
                                history.getId(),
                                history.getTicket().getId(),
                                history.getPreviousStatus(),
                                history.getNewStatus(),
                                history.getPerformedBy().getId(),
                                history.getPerformedBy().getName(),
                                history.getReason(),
                                history.getCreatedAt());
        }
}
