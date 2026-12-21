
package com.example.triage.shared.messaging.publisher;

import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.ReturnedMessage;

import tools.jackson.core.JacksonException;

import java.util.concurrent.TimeoutException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import com.example.triage.shared.messaging.config.RabbitMQConstants;

import org.mockito.ArgumentCaptor;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;

import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class RabbitMQEventPublisherTest {

    private static final UUID EVENT_ID = UUID.fromString(
            "550e8400-e29b-41d4-a716-446655440000");

    private static final Instant OCCURRED_AT = Instant.parse("2026-12-20T06:00:00Z");

    private static final Duration CONFIRMATION_TIMEOUT = Duration.ofSeconds(1);

    private RabbitTemplate rabbitTemplate;

    private ObjectMapper objectMapper;

    private RabbitMQEventPublisher publisher;

    @BeforeEach
    void setUp() {

        rabbitTemplate = mock(RabbitTemplate.class);

        objectMapper = JsonMapper.builder().build();

        publisher = new RabbitMQEventPublisher(
                rabbitTemplate,
                objectMapper,
                CONFIRMATION_TIMEOUT);
    }

    // Test fixtures

    private EventEnvelope<TicketCreatedMessage> createTicketCreatedEnvelope() {

        return new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_CREATED,
                1,
                OCCURRED_AT,
                new TicketCreatedMessage(101L));
    }

    private EventEnvelope<TicketStatusChangedMessage> createStatusChangedEnvelope() {

        return new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_STATUS_CHANGED,
                1,
                OCCURRED_AT,
                new TicketStatusChangedMessage(
                        101L,
                        "TKT-101",
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        5L,
                        3L,
                        201L));
    }

    // =========================
    // Publishing test helpers
    // =========================

    private void simulateSuccessfulBrokerConfirmation() {

        doAnswer(invocation -> {

            CorrelationData correlationData = invocation.getArgument(
                    3,
                    CorrelationData.class);

            correlationData.getFuture().complete(
                    new CorrelationData.Confirm(
                            true,
                            null));

            return null;

        }).when(rabbitTemplate).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));
    }

    private Message capturePublishedMessage(
            String expectedRoutingKey) {

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);

        verify(rabbitTemplate, times(1)).send(
                eq(RabbitMQConstants.TICKET_EVENTS_EXCHANGE),
                eq(expectedRoutingKey),
                messageCaptor.capture(),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);

        return messageCaptor.getValue();
    }

    // =========================
    // Batch 01
    // Constructor validation
    // =========================

    // PUB-01
    @Test
    void shouldCreatePublisherWithValidConfiguration() {

        RabbitMQEventPublisher result = assertDoesNotThrow(
                () -> new RabbitMQEventPublisher(
                        rabbitTemplate,
                        objectMapper,
                        CONFIRMATION_TIMEOUT));

        assertNotNull(result);

        verifyNoInteractions(rabbitTemplate);
    }

    // PUB-02
    @Test
    void shouldRejectNullRabbitTemplate() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new RabbitMQEventPublisher(
                        null,
                        objectMapper,
                        CONFIRMATION_TIMEOUT));

        assertEquals(
                "RabbitTemplate must not be null",
                exception.getMessage());
    }

    // PUB-03
    @Test
    void shouldRejectNullObjectMapper() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new RabbitMQEventPublisher(
                        rabbitTemplate,
                        null,
                        CONFIRMATION_TIMEOUT));

        assertEquals(
                "ObjectMapper must not be null",
                exception.getMessage());

        verifyNoInteractions(rabbitTemplate);
    }

    // PUB-04
    @Test
    void shouldRejectNullConfirmationTimeout() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new RabbitMQEventPublisher(
                        rabbitTemplate,
                        objectMapper,
                        null));

        assertEquals(
                "Confirmation timeout must not be null",
                exception.getMessage());

        verifyNoInteractions(rabbitTemplate);
    }

    // PUB-05
    @Test
    void shouldRejectInvalidConfirmationTimeouts() {

        Duration[] invalidTimeouts = {
                Duration.ZERO,
                Duration.ofSeconds(-1),
                Duration.ofMillis(-1),
                Duration.ofNanos(1)
        };

        for (Duration invalidTimeout : invalidTimeouts) {

            IllegalArgumentException exception = assertThrows(
                    IllegalArgumentException.class,
                    () -> new RabbitMQEventPublisher(
                            rabbitTemplate,
                            objectMapper,
                            invalidTimeout));

            assertEquals(
                    "Confirmation timeout must be positive",
                    exception.getMessage());
        }

        verifyNoInteractions(rabbitTemplate);
    }

    // =========================
    // Batch 02
    // Exchange and routing tests
    // =========================

    // PUB-10
    @Test
    void shouldPublishTicketCreatedEventUsingCorrectRoutingKey() {

        simulateSuccessfulBrokerConfirmation();

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        assertDoesNotThrow(
                () -> publisher.publish(envelope));

        verify(rabbitTemplate, times(1)).send(
                eq("triage.ticket.events"),
                eq("ticket.created"),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-11
    @Test
    void shouldPublishStatusChangedEventUsingCorrectRoutingKey() {

        simulateSuccessfulBrokerConfirmation();

        EventEnvelope<TicketStatusChangedMessage> envelope = createStatusChangedEnvelope();

        assertDoesNotThrow(
                () -> publisher.publish(envelope));

        verify(rabbitTemplate, times(1)).send(
                eq("triage.ticket.events"),
                eq("ticket.status.changed"),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // =========================
    // JSON serialization tests
    // =========================

    // PUB-12
    @Test
    void shouldSerializeTicketCreatedEventAsJsonMessage() {

        simulateSuccessfulBrokerConfirmation();

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        publisher.publish(envelope);

        Message message = capturePublishedMessage(
                RabbitMQConstants.TICKET_CREATED_ROUTING_KEY);

        String json = new String(
                message.getBody(),
                StandardCharsets.UTF_8);

        JsonNode root = objectMapper.readTree(json);

        assertAll(
                () -> assertEquals(
                        EVENT_ID.toString(),
                        root.get("eventId").asText()),

                () -> assertEquals(
                        "TICKET_CREATED",
                        root.get("eventType").asText()),

                () -> assertEquals(
                        1,
                        root.get("schemaVersion").asInt()),

                () -> assertEquals(
                        OCCURRED_AT.toString(),
                        root.get("occurredAt").asText()),

                () -> assertEquals(
                        101L,
                        root.get("payload")
                                .get("ticketId")
                                .asLong()),

                () -> assertEquals(
                        5,
                        root.size()),

                () -> assertEquals(
                        1,
                        root.get("payload").size()));
    }

    // PUB-13
    @Test
    void shouldSerializeStatusChangedEventAsJsonMessage() {

        simulateSuccessfulBrokerConfirmation();

        EventEnvelope<TicketStatusChangedMessage> envelope = createStatusChangedEnvelope();

        publisher.publish(envelope);

        Message message = capturePublishedMessage(
                RabbitMQConstants.TICKET_STATUS_CHANGED_ROUTING_KEY);

        String json = new String(
                message.getBody(),
                StandardCharsets.UTF_8);

        JsonNode root = objectMapper.readTree(json);

        JsonNode payload = root.get("payload");

        assertAll(
                () -> assertEquals(
                        EVENT_ID.toString(),
                        root.get("eventId").asText()),

                () -> assertEquals(
                        "TICKET_STATUS_CHANGED",
                        root.get("eventType").asText()),

                () -> assertEquals(
                        1,
                        root.get("schemaVersion").asInt()),

                () -> assertEquals(
                        OCCURRED_AT.toString(),
                        root.get("occurredAt").asText()),

                () -> assertEquals(
                        101L,
                        payload.get("ticketId").asLong()),

                () -> assertEquals(
                        "TKT-101",
                        payload.get("ticketNumber").asText()),

                () -> assertEquals(
                        "OPEN",
                        payload.get("previousStatus").asText()),

                () -> assertEquals(
                        "IN_PROGRESS",
                        payload.get("newStatus").asText()),

                () -> assertEquals(
                        5L,
                        payload.get("performedByUserId").asLong()),

                () -> assertEquals(
                        3L,
                        payload.get("assignedAgentId").asLong()),

                () -> assertEquals(
                        201L,
                        payload.get("statusHistoryId").asLong()),

                () -> assertFalse(
                        payload.has("reason")),

                () -> assertEquals(
                        5,
                        root.size()),

                () -> assertEquals(
                        7,
                        payload.size()));
    }

    // =========================
    // AMQP message properties
    // =========================

    // PUB-14
    @Test
    void shouldConfigureRequiredAmqpMessageProperties() {

        simulateSuccessfulBrokerConfirmation();

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        publisher.publish(envelope);

        Message message = capturePublishedMessage(
                RabbitMQConstants.TICKET_CREATED_ROUTING_KEY);

        MessageProperties properties = message.getMessageProperties();

        assertAll(
                () -> assertEquals(
                        "application/json",
                        properties.getContentType()),

                () -> assertEquals(
                        "UTF-8",
                        properties.getContentEncoding()),

                () -> assertEquals(
                        MessageDeliveryMode.PERSISTENT,
                        properties.getDeliveryMode()),

                () -> assertEquals(
                        EVENT_ID.toString(),
                        properties.getMessageId()),

                () -> assertEquals(
                        "TICKET_CREATED",
                        properties.getType()),

                () -> assertEquals(
                        Integer.valueOf(1),
                        properties.getHeaders()
                                .get("schemaVersion")));
    }

    // =========================
    // Event identity
    // =========================

    // PUB-15
    @Test
    void shouldPreserveEventIdentityAcrossMessageAndCorrelationData() {

        simulateSuccessfulBrokerConfirmation();

        EventEnvelope<TicketStatusChangedMessage> envelope = createStatusChangedEnvelope();

        publisher.publish(envelope);

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);

        ArgumentCaptor<CorrelationData> correlationCaptor = ArgumentCaptor.forClass(
                CorrelationData.class);

        verify(rabbitTemplate, times(1)).send(
                eq(RabbitMQConstants.TICKET_EVENTS_EXCHANGE),
                eq(RabbitMQConstants.TICKET_STATUS_CHANGED_ROUTING_KEY),
                messageCaptor.capture(),
                correlationCaptor.capture());

        Message message = messageCaptor.getValue();

        CorrelationData correlationData = correlationCaptor.getValue();

        MessageProperties properties = message.getMessageProperties();

        JsonNode root = objectMapper.readTree(
                new String(
                        message.getBody(),
                        StandardCharsets.UTF_8));

        String expectedEventId = envelope.eventId().toString();

        assertAll(
                () -> assertEquals(
                        expectedEventId,
                        root.get("eventId").asText()),

                () -> assertEquals(
                        expectedEventId,
                        properties.getMessageId()),

                () -> assertEquals(
                        expectedEventId,
                        correlationData.getId()),

                () -> assertEquals(
                        "TICKET_STATUS_CHANGED",
                        properties.getType()),

                () -> assertTrue(
                        correlationData.getFuture().isDone()),

                () -> assertTrue(
                        correlationData.getFuture()
                                .join()
                                .isAck()),

                () -> assertNull(
                        correlationData.getReturned()));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // =========================
    // Batch 03
    // Confirmation and failure handling
    // =========================

    // PUB-16
    @Test
    void shouldCompletePublishingWhenBrokerAcknowledgesEvent() {

        simulateSuccessfulBrokerConfirmation();

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        assertDoesNotThrow(
                () -> publisher.publish(envelope));

        ArgumentCaptor<CorrelationData> correlationCaptor = ArgumentCaptor.forClass(CorrelationData.class);

        verify(rabbitTemplate, times(1)).send(
                eq(RabbitMQConstants.TICKET_EVENTS_EXCHANGE),
                eq(RabbitMQConstants.TICKET_CREATED_ROUTING_KEY),
                any(Message.class),
                correlationCaptor.capture());

        CorrelationData correlationData = correlationCaptor.getValue();

        assertAll(
                () -> assertTrue(
                        correlationData.getFuture().isDone()),

                () -> assertTrue(
                        correlationData.getFuture()
                                .join()
                                .isAck()),

                () -> assertNull(
                        correlationData.getReturned()));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-17
    @Test
    void shouldThrowExceptionWhenBrokerNegativelyAcknowledgesEvent() {

        doAnswer(invocation -> {

            CorrelationData correlationData = invocation.getArgument(
                    3,
                    CorrelationData.class);

            correlationData.getFuture().complete(
                    new CorrelationData.Confirm(
                            false,
                            "Simulated broker rejection"));

            return null;

        }).when(rabbitTemplate).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        EventPublishingException exception = assertThrows(
                EventPublishingException.class,
                () -> publisher.publish(
                        createTicketCreatedEnvelope()));

        assertAll(
                () -> assertTrue(
                        exception.getMessage().contains(
                                "Broker negatively acknowledged event")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                EVENT_ID.toString())),

                () -> assertTrue(
                        exception.getMessage().contains(
                                "Simulated broker rejection")));

        verify(rabbitTemplate, times(1)).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-18
    @Test
    void shouldRejectReturnedMessageEvenWhenBrokerAcknowledgesEvent() {

        doAnswer(invocation -> {

            Message message = invocation.getArgument(
                    2,
                    Message.class);

            CorrelationData correlationData = invocation.getArgument(
                    3,
                    CorrelationData.class);

            ReturnedMessage returnedMessage = new ReturnedMessage(
                    message,
                    312,
                    "NO_ROUTE",
                    RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                    RabbitMQConstants.TICKET_CREATED_ROUTING_KEY);

            correlationData.setReturned(
                    returnedMessage);

            correlationData.getFuture().complete(
                    new CorrelationData.Confirm(
                            true,
                            null));

            return null;

        }).when(rabbitTemplate).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        EventPublishingException exception = assertThrows(
                EventPublishingException.class,
                () -> publisher.publish(
                        createTicketCreatedEnvelope()));

        assertAll(
                () -> assertTrue(
                        exception.getMessage().contains(
                                "Event was returned as unroutable")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                EVENT_ID.toString())),

                () -> assertTrue(
                        exception.getMessage().contains(
                                "replyCode=312")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                "NO_ROUTE")));

        verify(rabbitTemplate, times(1)).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-19
    @Test
    void shouldThrowExceptionWhenPublisherConfirmationTimesOut() {

        RabbitMQEventPublisher shortTimeoutPublisher = new RabbitMQEventPublisher(
                rabbitTemplate,
                objectMapper,
                Duration.ofMillis(50));

        // No ACK or NACK is simulated.
        // The confirmation future remains incomplete.

        EventPublishingException exception = assertThrows(
                EventPublishingException.class,
                () -> shortTimeoutPublisher.publish(
                        createTicketCreatedEnvelope()));

        assertAll(
                () -> assertTrue(
                        exception.getMessage().contains(
                                "Publisher confirmation timed out")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                "delivery outcome is unknown")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                EVENT_ID.toString())),

                () -> assertInstanceOf(
                        TimeoutException.class,
                        exception.getCause()));

        verify(rabbitTemplate, times(1)).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-20
    @Test
    void shouldRestoreThreadInterruptFlagWhenConfirmationIsInterrupted() {

        doAnswer(invocation -> {

            Thread.currentThread().interrupt();

            return null;

        }).when(rabbitTemplate).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        try {

            EventPublishingException exception = assertThrows(
                    EventPublishingException.class,
                    () -> publisher.publish(
                            createTicketCreatedEnvelope()));

            assertAll(
                    () -> assertTrue(
                            exception.getMessage().contains(
                                    "Publisher confirmation interrupted")),

                    () -> assertTrue(
                            exception.getMessage().contains(
                                    EVENT_ID.toString())),

                    () -> assertInstanceOf(
                            InterruptedException.class,
                            exception.getCause()),

                    () -> assertTrue(
                            Thread.currentThread().isInterrupted()));

        } finally {

            // Clear the interrupt flag so other tests
            // are not affected.

            Thread.interrupted();
        }

        verify(rabbitTemplate, times(1)).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-21
    @Test
    void shouldPreserveCauseWhenConfirmationCompletesExceptionally() {

        IllegalStateException originalCause = new IllegalStateException(
                "Simulated confirmation failure");

        doAnswer(invocation -> {

            CorrelationData correlationData = invocation.getArgument(
                    3,
                    CorrelationData.class);

            correlationData.getFuture()
                    .completeExceptionally(originalCause);

            return null;

        }).when(rabbitTemplate).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        EventPublishingException exception = assertThrows(
                EventPublishingException.class,
                () -> publisher.publish(
                        createTicketCreatedEnvelope()));

        assertAll(
                () -> assertTrue(
                        exception.getMessage().contains(
                                "Publisher confirmation failed")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                EVENT_ID.toString())),

                () -> assertSame(
                        originalCause,
                        exception.getCause()));

        verify(rabbitTemplate, times(1)).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-22
    @Test
    void shouldWrapRabbitMqPublishingException() {

        AmqpException originalCause = new AmqpException(
                "Simulated RabbitMQ publishing failure");

        doThrow(originalCause)
                .when(rabbitTemplate)
                .send(
                        anyString(),
                        anyString(),
                        any(Message.class),
                        any(CorrelationData.class));

        EventPublishingException exception = assertThrows(
                EventPublishingException.class,
                () -> publisher.publish(
                        createTicketCreatedEnvelope()));

        assertAll(
                () -> assertTrue(
                        exception.getMessage().contains(
                                "RabbitMQ publishing failed")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                EVENT_ID.toString())),

                () -> assertSame(
                        originalCause,
                        exception.getCause()));

        verify(rabbitTemplate, times(1)).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // PUB-23
    @Test
    void shouldRejectPublishingWhenJsonSerializationFails() {

        ObjectMapper failingObjectMapper = mock(ObjectMapper.class);

        JacksonException originalCause = mock(JacksonException.class);

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        when(failingObjectMapper.writeValueAsBytes(envelope))
                .thenThrow(originalCause);

        RabbitMQEventPublisher failingPublisher = new RabbitMQEventPublisher(
                rabbitTemplate,
                failingObjectMapper,
                CONFIRMATION_TIMEOUT);

        EventPublishingException exception = assertThrows(
                EventPublishingException.class,
                () -> failingPublisher.publish(envelope));

        assertAll(
                () -> assertTrue(
                        exception.getMessage().contains(
                                "Failed to serialize event")),

                () -> assertTrue(
                        exception.getMessage().contains(
                                EVENT_ID.toString())),

                () -> assertSame(
                        originalCause,
                        exception.getCause()));

        verify(failingObjectMapper, times(1))
                .writeValueAsBytes(envelope);

        verifyNoInteractions(rabbitTemplate);
    }

    // PUB-24
    @Test
    void shouldNotAutomaticallyRetryFailedPublishingOperation() {

        AmqpException originalCause = new AmqpException(
                "Simulated transient publishing failure");

        doThrow(originalCause)
                .doAnswer(invocation -> {

                    CorrelationData correlationData = invocation.getArgument(
                            3,
                            CorrelationData.class);

                    correlationData.getFuture().complete(
                            new CorrelationData.Confirm(
                                    true,
                                    null));

                    return null;

                }).when(rabbitTemplate).send(
                        anyString(),
                        anyString(),
                        any(Message.class),
                        any(CorrelationData.class));

        EventPublishingException exception = assertThrows(
                EventPublishingException.class,
                () -> publisher.publish(
                        createTicketCreatedEnvelope()));

        assertSame(
                originalCause,
                exception.getCause());

        verify(rabbitTemplate, times(1)).send(
                anyString(),
                anyString(),
                any(Message.class),
                any(CorrelationData.class));

        verifyNoMoreInteractions(rabbitTemplate);
    }

    // =========================
    // Event contract validation
    // =========================

    // PUB-06
    @Test
    void shouldRejectNullEventEnvelope() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> publisher.publish(null));

        assertEquals(
                "Event envelope must not be null",
                exception.getMessage());

        verifyNoInteractions(rabbitTemplate);
    }

    // PUB-07
    @Test
    void shouldRejectUnsupportedSchemaVersion() {

        EventEnvelope<TicketCreatedMessage> envelope = new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_CREATED,
                2,
                OCCURRED_AT,
                new TicketCreatedMessage(101L));

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> publisher.publish(envelope));

        assertEquals(
                "Unsupported event schema version: 2",
                exception.getMessage());

        verifyNoInteractions(rabbitTemplate);
    }

    // PUB-08
    @Test
    void shouldRejectInvalidTicketCreatedPayload() {

        EventEnvelope<TicketStatusChangedMessage> envelope = new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_CREATED,
                1,
                OCCURRED_AT,
                createStatusChangedEnvelope().payload());

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> publisher.publish(envelope));

        assertEquals(
                "TICKET_CREATED requires TicketCreatedMessage payload",
                exception.getMessage());

        verifyNoInteractions(rabbitTemplate);
    }

    // PUB-09
    @Test
    void shouldRejectInvalidTicketStatusChangedPayload() {

        EventEnvelope<TicketCreatedMessage> envelope = new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_STATUS_CHANGED,
                1,
                OCCURRED_AT,
                createTicketCreatedEnvelope().payload());

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> publisher.publish(envelope));

        assertEquals(
                "TICKET_STATUS_CHANGED requires TicketStatusChangedMessage payload",
                exception.getMessage());

        verifyNoInteractions(rabbitTemplate);
    }
}
