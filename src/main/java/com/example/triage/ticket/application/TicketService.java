
package com.example.triage.ticket.application;

import com.example.triage.identity.application.CustomerLookupService;
import com.example.triage.identity.domain.User;
import com.example.triage.ticket.api.dto.CreateTicketRequest;
import com.example.triage.ticket.api.dto.TicketResponse;
import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.infrastructure.TicketRepository;
import com.example.triage.ticket.application.event.TicketCreatedEvent;
import com.example.triage.shared.exception.ResourceNotFoundException;

import jakarta.persistence.EntityManager;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class TicketService {

        private final ApplicationEventPublisher eventPublisher;
        private final TicketRepository ticketRepository;
        private final CustomerLookupService customerLookupService;
        private final EntityManager entityManager;

        public TicketService(
                        TicketRepository ticketRepository,
                        CustomerLookupService customerLookupService,
                        ApplicationEventPublisher eventPublisher,
                        EntityManager entityManager) {
                this.ticketRepository = ticketRepository;
                this.customerLookupService = customerLookupService;
                this.eventPublisher = eventPublisher;
                this.entityManager = entityManager;
        }

        @Transactional
        public Ticket createTicket(CreateTicketRequest request) {

                Authentication authentication = SecurityContextHolder.getContext()
                                .getAuthentication();

                if (authentication == null
                                || !authentication.isAuthenticated()) {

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

                Ticket savedTicket = ticketRepository.save(ticket);

                eventPublisher.publishEvent(
                                new TicketCreatedEvent(savedTicket.getId()));

                return savedTicket;
        }

        @Transactional(readOnly = true)
        public List<Ticket> getMyTickets() {

                Authentication authentication = SecurityContextHolder.getContext()
                                .getAuthentication();

                if (authentication == null
                                || !authentication.isAuthenticated()) {

                        throw new IllegalStateException(
                                        "User is not authenticated");
                }

                String email = authentication.getName();

                User customer = customerLookupService.findActiveCustomerByEmail(email);

                return ticketRepository
                                .findByCustomerIdOrderByCreatedAtDesc(
                                                customer.getId());
        }

        @Transactional(readOnly = true)
        public Ticket getMyTicketById(Long ticketId) {

                Authentication authentication = SecurityContextHolder.getContext()
                                .getAuthentication();

                if (authentication == null
                                || !authentication.isAuthenticated()) {

                        throw new IllegalStateException(
                                        "User is not authenticated");
                }

                String email = authentication.getName();

                User customer = customerLookupService.findActiveCustomerByEmail(email);

                return ticketRepository
                                .findByIdAndCustomerId(
                                                ticketId,
                                                customer.getId())
                                .orElseThrow(() -> new ResourceNotFoundException(
                                                "Ticket not found"));
        }

        // Retrieve latest ticket state after automatic routing

        @Transactional(readOnly = true)
        public TicketResponse getLatestTicketResponse(Long ticketId) {

                Ticket ticket = getMyTicketById(ticketId);

                entityManager.refresh(ticket);

                return TicketResponse.from(ticket);
        }
}
