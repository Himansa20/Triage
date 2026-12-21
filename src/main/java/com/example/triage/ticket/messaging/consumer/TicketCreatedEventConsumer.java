
package com.example.triage.ticket.messaging.consumer;

import com.example.triage.shared.messaging.config.RabbitMQConstants;
import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;

import com.example.triage.ticket.api.dto.TicketAssignmentResponse;
import com.example.triage.ticket.application.TicketAssignmentService;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;

import lombok.extern.slf4j.Slf4j;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Slf4j
@Component
@ConditionalOnProperty(prefix = "app.messaging.rabbitmq", name = "enabled", havingValue = "true")
public class TicketCreatedEventConsumer {

    private final EventMessageDeserializer eventMessageDeserializer;

    private final TicketAssignmentService ticketAssignmentService;

    public TicketCreatedEventConsumer(
            EventMessageDeserializer eventMessageDeserializer,
            TicketAssignmentService ticketAssignmentService) {

        this.eventMessageDeserializer = Objects.requireNonNull(
                eventMessageDeserializer,
                "EventMessageDeserializer must not be null");

        this.ticketAssignmentService = Objects.requireNonNull(
                ticketAssignmentService,
                "TicketAssignmentService must not be null");
    }

    // =========================
    // Ticket creation processing
    // =========================

    @RabbitListener(id = "ticketCreatedEventConsumer", queues = RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE)
    public void handleTicketCreated(Message message) {

        EventEnvelope<TicketCreatedMessage> envelope = eventMessageDeserializer.deserialize(
                message,
                EventType.TICKET_CREATED,
                TicketCreatedMessage.class);

        Long ticketId = envelope.payload().ticketId();

        log.info(
                "Ticket creation event received: "
                        + "eventId={}, ticketId={}",
                envelope.eventId(),
                ticketId);

        try {

            TicketAssignmentResponse response = ticketAssignmentService.autoAssign(
                    ticketId,
                    null);

            if (response.changed()) {

                log.info(
                        "Ticket automatically assigned: "
                                + "eventId={}, ticketId={}, agentId={}",
                        envelope.eventId(),
                        ticketId,
                        response.assignedAgentId());

            } else {

                log.info(
                        "Automatic routing completed without "
                                + "assignment change: "
                                + "eventId={}, ticketId={}, reason={}",
                        envelope.eventId(),
                        ticketId,
                        response.message());
            }

        } catch (RuntimeException exception) {

            log.error(
                    "Ticket creation event processing failed: "
                            + "eventId={}, ticketId={}",
                    envelope.eventId(),
                    ticketId,
                    exception);

            throw exception;
        }
    }
}
