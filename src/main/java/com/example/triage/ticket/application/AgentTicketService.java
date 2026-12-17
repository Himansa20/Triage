
package com.example.triage.ticket.application;

import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.domain.User;

import com.example.triage.ticket.api.dto.AgentTicketResponse;
import com.example.triage.ticket.domain.Ticket;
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
public class AgentTicketService {

        private final TicketRepository ticketRepository;

        private final AgentProfileRepository agentProfileRepository;

        // GET ALL ASSIGNED TICKETS
        public List<AgentTicketResponse> getMyTickets(
                        User authenticatedUser) {
                AgentProfile agent = getAuthenticatedAgent(authenticatedUser);

                return ticketRepository
                                .findByAssignedAgent_IdOrderByCreatedAtDescIdDesc(
                                                agent.getId())
                                .stream()
                                .map(this::toResponse)
                                .toList();
        }
        // GET SINGLE ASSIGNED TICKET

        public AgentTicketResponse getMyTicket(
                        Long ticketId,
                        User authenticatedUser) {
                AgentProfile agent = getAuthenticatedAgent(authenticatedUser);

                if (ticketId == null || ticketId <= 0) {
                        throw new ResponseStatusException(
                                        HttpStatus.BAD_REQUEST,
                                        "A valid ticket ID is required");
                }

                Ticket ticket = ticketRepository
                                .findByIdAndAssignedAgent_Id(
                                                ticketId,
                                                agent.getId())
                                .orElseThrow(() -> new ResponseStatusException(
                                                HttpStatus.NOT_FOUND,
                                                "Ticket not found"));

                return toResponse(ticket);
        }

        // AUTHENTICATED AGENT RESOLUTION
        private AgentProfile getAuthenticatedAgent(
                        User authenticatedUser) {
                if (authenticatedUser == null
                                || authenticatedUser.getId() == null
                                || !authenticatedUser.isEnabled()
                                || authenticatedUser.getRole() == null
                                || !"AGENT".equals(
                                                authenticatedUser.getRole().name())) {

                        throw new ResponseStatusException(
                                        HttpStatus.FORBIDDEN,
                                        "Agent access is required");
                }

                AgentProfile agent = agentProfileRepository
                                .findByUserId(authenticatedUser.getId())
                                .orElseThrow(() -> new ResponseStatusException(
                                                HttpStatus.NOT_FOUND,
                                                "Agent profile not found"));

                User agentUser = agent.getUser();

                if (agentUser == null
                                || !agentUser.isEnabled()
                                || agentUser.getRole() == null
                                || !"AGENT".equals(
                                                agentUser.getRole().name())) {

                        throw new ResponseStatusException(
                                        HttpStatus.FORBIDDEN,
                                        "Agent account is disabled or ineligible");
                }

                return agent;
        }

        // RESPONSE MAPPING
        private AgentTicketResponse toResponse(
                        Ticket ticket) {
                User customer = ticket.getCustomer();

                AgentProfile assignedAgent = ticket.getAssignedAgent();

                return new AgentTicketResponse(
                                ticket.getId(),
                                ticket.getTicketNumber(),
                                ticket.getSubject(),
                                ticket.getDescription(),
                                ticket.getCategory(),
                                ticket.getStatus(),
                                customer.getId(),
                                customer.getName(),
                                assignedAgent.getId(),
                                ticket.getAssignmentType(),
                                ticket.getAssignedAt(),
                                ticket.getCreatedAt(),
                                ticket.getUpdatedAt());
        }
}
