
package com.example.triage.ticket.application;

import com.example.triage.identity.application.CustomerLookupService;
import com.example.triage.identity.domain.User;
import com.example.triage.ticket.api.dto.CreateTicketRequest;
import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.infrastructure.TicketRepository;

import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
// import org.springframework.http.HttpStatus;
// import org.springframework.web.server.ResponseStatusException;
import com.example.triage.shared.exception.ResourceNotFoundException;

@Service
public class TicketService {

        private final TicketRepository ticketRepository;
        private final CustomerLookupService customerLookupService;

        public TicketService(
                        TicketRepository ticketRepository,
                        CustomerLookupService customerLookupService) {
                this.ticketRepository = ticketRepository;
                this.customerLookupService = customerLookupService;
        }

        @Transactional
        public Ticket createTicket(CreateTicketRequest request) {

                Authentication authentication = SecurityContextHolder.getContext().getAuthentication();

                if (authentication == null || !authentication.isAuthenticated()) {
                        throw new IllegalStateException(
                                        "User must be authenticated to create a ticket");
                }

                String email = authentication.getName();

                User customer = customerLookupService.findActiveCustomerByEmail(email);

                Ticket ticket = new Ticket(
                                request.subject(),
                                request.description(),
                                request.category(),
                                customer);

                return ticketRepository.save(ticket);
        }

        @Transactional(readOnly = true)
        public List<Ticket> getMyTickets() {

                Authentication authentication = SecurityContextHolder.getContext().getAuthentication();

                if (authentication == null || !authentication.isAuthenticated()) {
                        throw new IllegalStateException("User is not authenticated");
                }

                String email = authentication.getName();

                User customer = customerLookupService.findActiveCustomerByEmail(email);

                return ticketRepository.findByCustomerIdOrderByCreatedAtDesc(
                                customer.getId());
        }

        @Transactional(readOnly = true)
        public Ticket getMyTicketById(Long ticketId) {

                Authentication authentication = SecurityContextHolder.getContext().getAuthentication();

                if (authentication == null || !authentication.isAuthenticated()) {
                        throw new IllegalStateException("User is not authenticated");
                }

                String email = authentication.getName();

                User customer = customerLookupService.findActiveCustomerByEmail(email);

                return ticketRepository
                                .findByIdAndCustomerId(ticketId, customer.getId())
                                .orElseThrow(() -> new ResourceNotFoundException("Ticket not found"));
        }
}
