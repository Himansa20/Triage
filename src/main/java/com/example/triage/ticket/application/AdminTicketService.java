
package com.example.triage.ticket.application;

import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.identity.domain.User;

import com.example.triage.ticket.api.dto.AdminTicketResponse;
import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.infrastructure.TicketRepository;

import lombok.RequiredArgsConstructor;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class AdminTicketService {

        private static final List<TicketStatus> ACTIVE_STATUSES = TicketStatus.activeStatuses();

        private final TicketRepository ticketRepository;

        // GET ALL TICKETS

        public List<AdminTicketResponse> getAllTickets(
                        User authenticatedUser) {
                validateAdministrator(authenticatedUser);

                return ticketRepository
                                .findAllByOrderByCreatedAtDescIdDesc()
                                .stream()
                                .map(this::toResponse)
                                .toList();
        }

        // GET UNASSIGNED ACTIVE TICKETS
        public List<AdminTicketResponse> getUnassignedTickets(
                        User authenticatedUser) {
                validateAdministrator(authenticatedUser);

                return ticketRepository
                                .findByAssignedAgentIsNullAndStatusInOrderByCreatedAtDescIdDesc(
                                                ACTIVE_STATUSES)
                                .stream()
                                .map(this::toResponse)
                                .toList();
        }

        // GET INDIVIDUAL TICKET
        public AdminTicketResponse getTicket(
                        Long ticketId,
                        User authenticatedUser) {
                validateAdministrator(authenticatedUser);

                if (ticketId == null || ticketId <= 0) {
                        throw new ResponseStatusException(
                                        HttpStatus.BAD_REQUEST,
                                        "A valid ticket ID is required");
                }

                Ticket ticket = ticketRepository
                                .findById(ticketId)
                                .orElseThrow(() -> new ResponseStatusException(
                                                HttpStatus.NOT_FOUND,
                                                "Ticket not found"));

                return toResponse(ticket);
        }

        // ADMINISTRATOR VALIDATION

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

        // RESPONSE MAPPING

        private AdminTicketResponse toResponse(Ticket ticket) {

                User customer = ticket.getCustomer();

                AgentProfile agent = ticket.getAssignedAgent();

                return new AdminTicketResponse(
                                ticket.getId(),
                                ticket.getTicketNumber(),
                                ticket.getSubject(),
                                ticket.getDescription(),
                                ticket.getCategory(),
                                ticket.getStatus(),
                                customer.getId(),
                                customer.getName(),
                                ticket.isAssigned(),
                                agent == null
                                                ? null
                                                : agent.getId(),
                                agent == null
                                                ? null
                                                : agent.getUser().getName(),
                                ticket.getAssignmentType(),
                                ticket.getAssignedAt(),
                                ticket.getCreatedAt(),
                                ticket.getUpdatedAt());
        }
}
