
package com.example.triage.ticket.messaging.bridge;

import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.shared.messaging.publisher.RabbitMQEventPublisher;

import com.example.triage.ticket.application.event.TicketCreatedEvent;
import com.example.triage.ticket.application.event.TicketStatusChangedEvent;

import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import lombok.extern.slf4j.Slf4j;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.util.Objects;

@Slf4j
@Component
@ConditionalOnProperty(prefix = "app.messaging.rabbitmq", name = "enabled", havingValue = "true")
public class TicketEventBridge {

    private final RabbitMQEventPublisher eventPublisher;

    public TicketEventBridge(
            RabbitMQEventPublisher eventPublisher) {

        this.eventPublisher = Objects.requireNonNull(
                eventPublisher,
                "RabbitMQ event publisher must not be null");
    }

    // =========================
    // Ticket creation integration
    // =========================

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = false)
    public void handleTicketCreated(
            TicketCreatedEvent event) {

        Objects.requireNonNull(
                event,
                "Ticket created event must not be null");

        TicketCreatedMessage payload = new TicketCreatedMessage(
                event.ticketId());

        EventEnvelope<TicketCreatedMessage> envelope = EventEnvelope.create(
                EventType.TICKET_CREATED,
                event.occurredAt(),
                payload);

        publishSafely(
                envelope,
                event.ticketId());
    }

    // =========================
    // Ticket lifecycle integration
    // =========================

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = false)
    public void handleTicketStatusChanged(
            TicketStatusChangedEvent event) {

        Objects.requireNonNull(
                event,
                "Ticket status changed event must not be null");

        TicketStatusChangedMessage payload = new TicketStatusChangedMessage(
                event.ticketId(),
                event.ticketNumber(),
                event.previousStatus(),
                event.newStatus(),
                event.performedByUserId(),
                event.assignedAgentId(),
                event.statusHistoryId());

        EventEnvelope<TicketStatusChangedMessage> envelope = EventEnvelope.create(
                EventType.TICKET_STATUS_CHANGED,
                event.eventOccurredAt(),
                payload);

        publishSafely(
                envelope,
                event.ticketId());
    }

    // =========================
    // Post-commit failure handling
    // =========================

    private void publishSafely(
            EventEnvelope<?> envelope,
            Long ticketId) {

        try {

            eventPublisher.publish(envelope);

        } catch (RuntimeException exception) {

            log.error(
                    "Post-commit RabbitMQ publishing failed: "
                            + "eventId={}, eventType={}, ticketId={}. "
                            + "Database changes remain committed. "
                            + "Message delivery is not guaranteed.",
                    envelope.eventId(),
                    envelope.eventType(),
                    ticketId,
                    exception);
        }
    }
}
