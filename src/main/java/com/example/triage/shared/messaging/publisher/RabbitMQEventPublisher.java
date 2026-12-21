
package com.example.triage.shared.messaging.publisher;

import com.example.triage.shared.messaging.config.RabbitMQConstants;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import lombok.extern.slf4j.Slf4j;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Component
@ConditionalOnProperty(prefix = "app.messaging.rabbitmq", name = "enabled", havingValue = "true")
public class RabbitMQEventPublisher {

    private final RabbitTemplate rabbitTemplate;

    private final ObjectMapper objectMapper;

    private final Duration confirmationTimeout;

    public RabbitMQEventPublisher(
            RabbitTemplate rabbitTemplate,
            ObjectMapper objectMapper,
            @Value("${app.messaging.rabbitmq.publisher-confirm-timeout:5s}") Duration confirmationTimeout) {

        this.rabbitTemplate = Objects.requireNonNull(
                rabbitTemplate,
                "RabbitTemplate must not be null");

        this.objectMapper = Objects.requireNonNull(
                objectMapper,
                "ObjectMapper must not be null");

        this.confirmationTimeout = Objects.requireNonNull(
                confirmationTimeout,
                "Confirmation timeout must not be null");

        if (confirmationTimeout.toMillis() <= 0) {

            throw new IllegalArgumentException(
                    "Confirmation timeout must be positive");
        }
    }

    // =========================
    // Public publishing operation
    // =========================

    public void publish(EventEnvelope<?> envelope) {

        Objects.requireNonNull(
                envelope,
                "Event envelope must not be null");

        validateSchemaVersion(envelope);

        String routingKey = resolveRoutingKey(envelope);

        Message message = createMessage(envelope);

        CorrelationData correlationData = new CorrelationData(
                envelope.eventId().toString());

        log.debug(
                "Publishing event: eventId={}, eventType={}, routingKey={}",
                envelope.eventId(),
                envelope.eventType(),
                routingKey);

        try {

            rabbitTemplate.send(
                    RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                    routingKey,
                    message,
                    correlationData);

            awaitConfirmation(
                    envelope,
                    correlationData);

        } catch (AmqpException exception) {

            throw new EventPublishingException(
                    "RabbitMQ publishing failed for event: "
                            + envelope.eventId(),
                    exception);
        }

        log.info(
                "Event published successfully: eventId={}, eventType={}, routingKey={}",
                envelope.eventId(),
                envelope.eventType(),
                routingKey);
    }

    // =========================
    // Schema validation
    // =========================

    private void validateSchemaVersion(
            EventEnvelope<?> envelope) {

        if (envelope.schemaVersion() != EventEnvelope.CURRENT_SCHEMA_VERSION) {

            throw new IllegalArgumentException(
                    "Unsupported event schema version: "
                            + envelope.schemaVersion());
        }
    }

    // =========================
    // Routing and payload validation
    // =========================

    private String resolveRoutingKey(
            EventEnvelope<?> envelope) {

        return switch (envelope.eventType()) {

            case TICKET_CREATED -> {

                if (!(envelope.payload() instanceof TicketCreatedMessage)) {

                    throw new IllegalArgumentException(
                            "TICKET_CREATED requires TicketCreatedMessage payload");
                }

                yield RabbitMQConstants.TICKET_CREATED_ROUTING_KEY;
            }

            case TICKET_STATUS_CHANGED -> {

                if (!(envelope.payload() instanceof TicketStatusChangedMessage)) {

                    throw new IllegalArgumentException(
                            "TICKET_STATUS_CHANGED requires TicketStatusChangedMessage payload");
                }

                yield RabbitMQConstants.TICKET_STATUS_CHANGED_ROUTING_KEY;
            }
        };
    }

    // =========================
    // JSON message construction
    // =========================

    private Message createMessage(
            EventEnvelope<?> envelope) {

        byte[] body;

        try {

            body = objectMapper.writeValueAsBytes(
                    envelope);

        } catch (tools.jackson.core.JacksonException exception) {

            throw new EventPublishingException(
                    "Failed to serialize event: "
                            + envelope.eventId(),
                    exception);
        }

        MessageProperties properties = new MessageProperties();

        properties.setContentType(
                MessageProperties.CONTENT_TYPE_JSON);

        properties.setContentEncoding("UTF-8");

        properties.setDeliveryMode(
                MessageDeliveryMode.PERSISTENT);

        properties.setMessageId(
                envelope.eventId().toString());

        properties.setType(
                envelope.eventType().name());

        properties.setHeader(
                "schemaVersion",
                envelope.schemaVersion());

        return new Message(body, properties);
    }

    // =========================
    // Confirmation and return handling
    // =========================

    private void awaitConfirmation(
            EventEnvelope<?> envelope,
            CorrelationData correlationData) {

        try {

            CorrelationData.Confirm confirmation = correlationData.getFuture().get(
                    confirmationTimeout.toMillis(),
                    TimeUnit.MILLISECONDS);

            ReturnedMessage returnedMessage = correlationData.getReturned();

            if (returnedMessage != null) {

                throw new EventPublishingException(
                        "Event was returned as unroutable: "
                                + envelope.eventId()
                                + ", replyCode="
                                + returnedMessage.getReplyCode()
                                + ", replyText="
                                + returnedMessage.getReplyText());
            }

            if (!confirmation.isAck()) {

                throw new EventPublishingException(
                        "Broker negatively acknowledged event: "
                                + envelope.eventId()
                                + ", reason="
                                + confirmation.getReason());
            }

        } catch (TimeoutException exception) {

            throw new EventPublishingException(
                    "Publisher confirmation timed out; "
                            + "delivery outcome is unknown for event: "
                            + envelope.eventId(),
                    exception);

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new EventPublishingException(
                    "Publisher confirmation interrupted for event: "
                            + envelope.eventId(),
                    exception);

        } catch (ExecutionException exception) {

            throw new EventPublishingException(
                    "Publisher confirmation failed for event: "
                            + envelope.eventId(),
                    exception.getCause());
        }
    }
}
