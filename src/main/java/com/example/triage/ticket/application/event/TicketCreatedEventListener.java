
package com.example.triage.ticket.application.event;

import com.example.triage.ticket.api.dto.TicketAssignmentResponse;
import com.example.triage.ticket.application.TicketAssignmentService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "app.messaging.rabbitmq", name = "enabled", havingValue = "false", matchIfMissing = true)
public class TicketCreatedEventListener {

        private final TicketAssignmentService ticketAssignmentService;

        @Async("ticketRoutingExecutor")
        @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
        public void handleTicketCreated(
                        TicketCreatedEvent event) {

                Long ticketId = event.ticketId();

                log.info(
                                "Automatic routing started for ticketId={}",
                                ticketId);

                try {

                        TicketAssignmentResponse response = ticketAssignmentService.autoAssign(
                                        ticketId,
                                        null);

                        if (response.changed()) {

                                log.info(
                                                "Ticket automatically assigned: "
                                                                + "ticketId={}, agentId={}",
                                                ticketId,
                                                response.assignedAgentId());

                        } else {

                                log.info(
                                                "Automatic routing completed without "
                                                                + "assignment change: "
                                                                + "ticketId={}, reason={}",
                                                ticketId,
                                                response.message());
                        }

                } catch (Exception exception) {

                        log.error(
                                        "Automatic routing failed for ticketId={}. "
                                                        + "Original ticket remains persisted.",
                                        ticketId,
                                        exception);
                }
        }
}
