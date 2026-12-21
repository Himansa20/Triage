
package com.example.triage.ticket.messaging.consumer;

import com.example.triage.shared.messaging.config.RabbitMQConstants;
import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;

import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import lombok.extern.slf4j.Slf4j;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Slf4j
@Component
@ConditionalOnProperty(prefix = "app.messaging.rabbitmq", name = "enabled", havingValue = "true")
public class TicketStatusChangedEventConsumer {

    private final EventMessageDeserializer eventMessageDeserializer;

    public TicketStatusChangedEventConsumer(
            EventMessageDeserializer eventMessageDeserializer) {

        this.eventMessageDeserializer = Objects.requireNonNull(
                eventMessageDeserializer,
                "EventMessageDeserializer must not be null");
    }

    // =========================
    // Ticket lifecycle processing
    // =========================

    @RabbitListener(id = "ticketStatusChangedEventConsumer", queues = RabbitMQConstants.TICKET_LIFECYCLE_QUEUE)
    public void handleTicketStatusChanged(Message message) {

        EventEnvelope<TicketStatusChangedMessage> envelope = eventMessageDeserializer.deserialize(
                message,
                EventType.TICKET_STATUS_CHANGED,
                TicketStatusChangedMessage.class);

        TicketStatusChangedMessage payload = envelope.payload();

        log.info(
                "Ticket status change event processed: "
                        + "eventId={}, "
                        + "ticketId={}, "
                        + "ticketNumber={}, "
                        + "previousStatus={}, "
                        + "newStatus={}, "
                        + "performedByUserId={}, "
                        + "assignedAgentId={}, "
                        + "statusHistoryId={}, "
                        + "occurredAt={}",
                envelope.eventId(),
                payload.ticketId(),
                payload.ticketNumber(),
                payload.previousStatus(),
                payload.newStatus(),
                payload.performedByUserId(),
                payload.assignedAgentId(),
                payload.statusHistoryId(),
                envelope.occurredAt());
    }
}
