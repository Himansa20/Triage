
package com.example.triage.ticket.infrastructure;

import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface TicketRepository extends JpaRepository<Ticket, Long> {

    List<Ticket> findByCustomerIdOrderByCreatedAtDesc(Long customerId);

    Optional<Ticket> findByTicketNumber(String ticketNumber);

    Optional<Ticket> findByIdAndCustomerId(Long id, Long customerId);

    List<Ticket> findByStatusOrderByCreatedAtAsc(TicketStatus status);
}
