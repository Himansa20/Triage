
package com.example.triage.ticket.infrastructure;

import com.example.triage.ticket.domain.Ticket;
import com.example.triage.ticket.domain.TicketStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.Lock;
import java.util.List;
import java.util.Optional;

public interface TicketRepository extends JpaRepository<Ticket, Long> {
        List<Ticket> findByAssignedAgent_IdOrderByCreatedAtDescIdDesc(
                        Long agentId);

        List<Ticket> findByCustomerIdOrderByCreatedAtDesc(Long customerId);

        List<Ticket> findAllByOrderByCreatedAtDescIdDesc();

        List<Ticket> findByAssignedAgentIsNullAndStatusInOrderByCreatedAtDescIdDesc(
                        Collection<TicketStatus> statuses);

        Optional<Ticket> findByIdAndAssignedAgent_Id(
                        Long ticketId,
                        Long agentId);

        Optional<Ticket> findByTicketNumber(String ticketNumber);

        Optional<Ticket> findByIdAndCustomerId(Long id, Long customerId);

        long countByAssignedAgent_IdAndStatusIn(
                        Long agentId,
                        Collection<TicketStatus> statuses);

        List<Ticket> findByStatusOrderByCreatedAtAsc(TicketStatus status);

        interface AgentWorkload {

                Long getAgentId();

                Long getActiveTicketCount();
        }

        @Lock(LockModeType.PESSIMISTIC_WRITE)
        @Query("""
                        SELECT t
                        FROM Ticket t
                        WHERE t.id = :ticketId
                        """)
        Optional<Ticket> findByIdForUpdate(
                        @Param("ticketId") Long ticketId);

        @Query("""
                        SELECT
                            t.assignedAgent.id AS agentId,
                            COUNT(t.id) AS activeTicketCount
                        FROM Ticket t
                        WHERE t.assignedAgent.id IN :agentIds
                          AND t.status IN :statuses
                        GROUP BY t.assignedAgent.id
                        """)
        List<AgentWorkload> countActiveTicketsByAgentIds(
                        @Param("agentIds") Collection<Long> agentIds,

                        @Param("statuses") Collection<TicketStatus> statuses);
}
