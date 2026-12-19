
package com.example.triage.ticket.infrastructure;

import com.example.triage.ticket.domain.TicketStatusHistory;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface TicketStatusHistoryRepository
        extends JpaRepository<TicketStatusHistory, Long> {

    List<TicketStatusHistory> findByTicket_IdOrderByCreatedAtDescIdDesc(
            Long ticketId);

    Optional<TicketStatusHistory> findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
            Long ticketId);

    long countByTicket_Id(Long ticketId);
}
