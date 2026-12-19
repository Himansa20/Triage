
package com.example.triage.ticket.api;

import com.example.triage.identity.domain.User;
import com.example.triage.identity.infrastructure.UserRepository;

import com.example.triage.ticket.api.dto.AdminTicketResponse;
import com.example.triage.ticket.api.dto.AssignTicketRequest;
import com.example.triage.ticket.api.dto.UnassignTicketRequest;
import com.example.triage.ticket.api.dto.TicketAssignmentResponse;
import com.example.triage.ticket.api.dto.AssignmentHistoryResponse;

import com.example.triage.ticket.application.AdminTicketService;
import com.example.triage.ticket.application.TicketAssignmentService;

import jakarta.validation.Valid;

import lombok.RequiredArgsConstructor;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;

import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;
import com.example.triage.ticket.api.dto.TicketStatusUpdateResponse;
import com.example.triage.ticket.api.dto.StatusHistoryResponse;
import com.example.triage.ticket.application.TicketLifecycleService;

import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.util.List;

@RestController
@RequestMapping("/api/admin/tickets")
@RequiredArgsConstructor
@PreAuthorize("hasRole('ADMIN')")
@SecurityRequirement(name = "bearerAuth")
public class AdminTicketController {

        private final AdminTicketService adminTicketService;
        private final TicketAssignmentService ticketAssignmentService;
        private final TicketLifecycleService ticketLifecycleService;
        private final UserRepository userRepository;
        // GET ALL TICKETS

        @GetMapping
        public ResponseEntity<List<AdminTicketResponse>> getAllTickets(Authentication authentication) {

                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                adminTicketService.getAllTickets(admin));
        }
        // GET UNASSIGNED ACTIVE TICKETS

        @GetMapping("/unassigned")
        public ResponseEntity<List<AdminTicketResponse>> getUnassignedTickets(Authentication authentication) {

                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                adminTicketService.getUnassignedTickets(admin));
        }

        // GET TICKET DETAILS

        @GetMapping("/{id}")
        public ResponseEntity<AdminTicketResponse> getTicket(
                        @PathVariable("id") Long ticketId,
                        Authentication authentication) {
                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                adminTicketService.getTicket(
                                                ticketId,
                                                admin));
        }

        // MANUAL ASSIGNMENT / REASSIGNMENT

        @PatchMapping("/{id}/assign")
        public ResponseEntity<TicketAssignmentResponse> assignTicket(
                        @PathVariable("id") Long ticketId,
                        @Valid @RequestBody AssignTicketRequest request,
                        Authentication authentication) {
                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                ticketAssignmentService.assignManually(
                                                ticketId,
                                                request,
                                                admin));
        }
        // UNASSIGN TICKET

        @PatchMapping("/{id}/unassign")
        public ResponseEntity<TicketAssignmentResponse> unassignTicket(
                        @PathVariable("id") Long ticketId,
                        @Valid @RequestBody UnassignTicketRequest request,
                        Authentication authentication) {
                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                ticketAssignmentService.unassign(
                                                ticketId,
                                                request,
                                                admin));
        }
        // TRIGGER AUTOMATIC ASSIGNMENT

        @PostMapping("/{id}/auto-assign")
        public ResponseEntity<TicketAssignmentResponse> autoAssignTicket(
                        @PathVariable("id") Long ticketId,
                        Authentication authentication) {
                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                ticketAssignmentService.autoAssign(
                                                ticketId,
                                                admin));
        }
        // GET ASSIGNMENT HISTORY

        @GetMapping("/{id}/assignment-history")
        public ResponseEntity<List<AssignmentHistoryResponse>> getAssignmentHistory(
                        @PathVariable("id") Long ticketId,
                        Authentication authentication) {
                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                ticketAssignmentService.getAssignmentHistory(
                                                ticketId,
                                                admin));
        }

        // UPDATE TICKET STATUS

        @PatchMapping("/{id}/status")
        public ResponseEntity<TicketStatusUpdateResponse> updateTicketStatus(
                        @PathVariable("id") Long ticketId,
                        @Valid @RequestBody UpdateTicketStatusRequest request,
                        Authentication authentication) {

                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                ticketLifecycleService.updateStatus(
                                                ticketId,
                                                request,
                                                admin));
        }

        // GET TICKET STATUS HISTORY

        @GetMapping("/{id}/status-history")
        public ResponseEntity<List<StatusHistoryResponse>> getStatusHistory(
                        @PathVariable("id") Long ticketId,
                        Authentication authentication) {

                User admin = getAuthenticatedAdmin(authentication);

                return ResponseEntity.ok(
                                ticketLifecycleService.getStatusHistory(
                                                ticketId,
                                                admin));
        }

        // Authenticated Admin Resolution

        private User getAuthenticatedAdmin(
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
                                || !"ADMIN".equals(user.getRole().name())) {

                        throw new ResponseStatusException(
                                        HttpStatus.FORBIDDEN,
                                        "Administrator access is required");
                }

                return user;
        }
}
