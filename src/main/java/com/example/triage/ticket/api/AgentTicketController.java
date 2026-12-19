
package com.example.triage.ticket.api;

import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.ticket.api.dto.AgentTicketResponse;
import com.example.triage.ticket.application.AgentTicketService;

import io.swagger.v3.oas.annotations.security.SecurityRequirement;

import lombok.RequiredArgsConstructor;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import org.springframework.web.server.ResponseStatusException;

import java.util.List;

import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;
import com.example.triage.ticket.api.dto.TicketStatusUpdateResponse;
import com.example.triage.ticket.application.TicketLifecycleService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.RequestBody;

@RestController
@RequestMapping("/api/agents/me/tickets")
@RequiredArgsConstructor
@PreAuthorize("hasRole('AGENT')")
@SecurityRequirement(name = "bearerAuth")
public class AgentTicketController {

        private final AgentTicketService agentTicketService;
        private final TicketLifecycleService ticketLifecycleService;
        private final UserRepository userRepository;

        // GET MY ASSIGNED TICKETS

        @GetMapping
        public ResponseEntity<List<AgentTicketResponse>> getMyTickets(Authentication authentication) {

                User agent = getAuthenticatedAgent(authentication);

                return ResponseEntity.ok(
                                agentTicketService.getMyTickets(agent));
        }

        // GET MY ASSIGNED TICKET DETAILS

        @GetMapping("/{id}")
        public ResponseEntity<AgentTicketResponse> getMyTicket(
                        @PathVariable("id") Long ticketId,
                        Authentication authentication) {
                User agent = getAuthenticatedAgent(authentication);

                return ResponseEntity.ok(
                                agentTicketService.getMyTicket(
                                                ticketId,
                                                agent));
        }

        // UPDATE MY ASSIGNED TICKET STATUS

        @PatchMapping("/{id}/status")
        public ResponseEntity<TicketStatusUpdateResponse> updateMyTicketStatus(
                        @PathVariable("id") Long ticketId,
                        @Valid @RequestBody UpdateTicketStatusRequest request,
                        Authentication authentication) {

                User agent = getAuthenticatedAgent(authentication);

                return ResponseEntity.ok(
                                ticketLifecycleService.updateStatus(
                                                ticketId,
                                                request,
                                                agent));
        }

        // AUTHENTICATED AGENT RESOLUTION
        private User getAuthenticatedAgent(
                        Authentication authentication) {
                if (authentication == null
                                || !authentication.isAuthenticated()) {

                        throw new ResponseStatusException(
                                        HttpStatus.UNAUTHORIZED,
                                        "Authentication is required");
                }

                User user = userRepository
                                .findByEmail(authentication.getName())
                                .orElseThrow(() -> new ResponseStatusException(
                                                HttpStatus.UNAUTHORIZED,
                                                "Authenticated user not found"));

                if (!user.isEnabled()
                                || user.getRole() == null
                                || !"AGENT".equals(user.getRole().name())) {

                        throw new ResponseStatusException(
                                        HttpStatus.FORBIDDEN,
                                        "Agent access is required");
                }

                return user;
        }
}
