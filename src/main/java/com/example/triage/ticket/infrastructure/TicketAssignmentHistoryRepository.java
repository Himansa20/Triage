
package com.example.triage.ticket.infrastructure;

import com.example.triage.ticket.domain.TicketAssignmentHistory;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface TicketAssignmentHistoryRepository
        extends JpaRepository<TicketAssignmentHistory, Long> {

    List<TicketAssignmentHistory> findByTicket_IdOrderByCreatedAtDescIdDesc(
            Long ticketId);

    Optional<TicketAssignmentHistory> findFirstByTicket_IdOrderByCreatedAtDescIdDesc(
            Long ticketId);

    long countByTicket_Id(Long ticketId);
}
