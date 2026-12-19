
package com.example.triage.ticket.api;

import com.example.triage.ticket.api.dto.CreateTicketRequest;
import com.example.triage.ticket.api.dto.TicketResponse;
import com.example.triage.ticket.application.TicketService;
import com.example.triage.ticket.domain.Ticket;

import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

import com.example.triage.ticket.api.dto.UpdateTicketStatusRequest;
import com.example.triage.ticket.api.dto.TicketStatusUpdateResponse;
import com.example.triage.ticket.api.dto.StatusHistoryResponse;
import com.example.triage.ticket.application.TicketLifecycleService;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.List;

@RestController
@RequestMapping("/api/tickets")
@SecurityRequirement(name = "bearerAuth")
@RequiredArgsConstructor
public class TicketController {
    private final TicketService ticketService;

    // public TicketController(TicketService ticketService) {
    // this.ticketService = ticketService;
    // }
    @PostMapping
    public ResponseEntity<TicketResponse> createTicket(
            @Valid @RequestBody CreateTicketRequest request) {

        Ticket createdTicket = ticketService.createTicket(request);

        TicketResponse latestTicket = ticketService.getLatestTicketResponse(
                createdTicket.getId());

        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(latestTicket);
    }

    @GetMapping
    public ResponseEntity<List<TicketResponse>> getMyTickets() {

        List<TicketResponse> response = ticketService.getMyTickets()
                .stream()
                .map(TicketResponse::from)
                .toList();

        return ResponseEntity.ok(response);
    }

    @GetMapping("/{id}")
    public ResponseEntity<TicketResponse> getMyTicketById(
            @PathVariable("id") Long id) {

        Ticket ticket = ticketService.getMyTicketById(id);

        TicketResponse response = TicketResponse.from(ticket);

        return ResponseEntity.ok(response);
    }

}
