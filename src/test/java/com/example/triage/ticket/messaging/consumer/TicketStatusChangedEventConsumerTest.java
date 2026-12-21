
package com.example.triage.ticket.messaging.consumer;

import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;

import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(OutputCaptureExtension.class)
class TicketStatusChangedEventConsumerTest {

    private static final UUID EVENT_ID = UUID.fromString(
            "550e8400-e29b-41d4-a716-446655440000");

    private static final Long TICKET_ID = 101L;

    private static final String TICKET_NUMBER = "TKT-101";

    private static final Long PERFORMED_BY_USER_ID = 201L;

    private static final Long AGENT_ID = 301L;

    private static final Long STATUS_HISTORY_ID = 401L;

    private static final Instant OCCURRED_AT = Instant.parse("2026-12-21T10:30:00Z");

    private JsonMapper objectMapper;

    private EventMessageDeserializer deserializer;

    private TicketStatusChangedEventConsumer consumer;

    @BeforeEach
    void setUp() {

        objectMapper = JsonMapper.builder().build();

        deserializer = new EventMessageDeserializer(
                objectMapper);

        consumer = new TicketStatusChangedEventConsumer(
                deserializer);
    }

    // LCU-01
    @Test
    void shouldRejectNullDeserializer() {

        assertThatThrownBy(
                () -> new TicketStatusChangedEventConsumer(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage(
                        "EventMessageDeserializer must not be null");
    }

    // LCU-02
    @Test
    void shouldDelegateToCorrectDeserializer() {

        EventMessageDeserializer mockedDeserializer = mock(EventMessageDeserializer.class);

        TicketStatusChangedEventConsumer mockedConsumer = new TicketStatusChangedEventConsumer(
                mockedDeserializer);

        Message incomingMessage = validMessage();

        EventEnvelope<TicketStatusChangedMessage> envelope = validEnvelope();

        when(mockedDeserializer.deserialize(
                incomingMessage,
                EventType.TICKET_STATUS_CHANGED,
                TicketStatusChangedMessage.class))
                .thenReturn(envelope);

        assertThatCode(() -> mockedConsumer.handleTicketStatusChanged(
                incomingMessage))
                .doesNotThrowAnyException();

        verify(mockedDeserializer, times(1))
                .deserialize(
                        incomingMessage,
                        EventType.TICKET_STATUS_CHANGED,
                        TicketStatusChangedMessage.class);

        verifyNoMoreInteractions(mockedDeserializer);
    }

    // LCU-03
    @Test
    void shouldProcessValidLifecycleEvent() {

        assertThatCode(() -> consumer.handleTicketStatusChanged(
                validMessage()))
                .doesNotThrowAnyException();
    }

    // LCU-04
    @Test
    void shouldProcessLifecycleEventWithoutAssignedAgent() {

        EventEnvelope<TicketStatusChangedMessage> envelope = lifecycleEnvelope(
                TicketStatus.OPEN,
                TicketStatus.IN_PROGRESS,
                null);

        Message incomingMessage = message(
                objectMapper.writeValueAsString(envelope));

        assertThatCode(() -> consumer.handleTicketStatusChanged(
                incomingMessage))
                .doesNotThrowAnyException();
    }

    // LCU-05
    @ParameterizedTest
    @CsvSource({
            "OPEN, IN_PROGRESS",
            "IN_PROGRESS, PENDING",
            "IN_PROGRESS, RESOLVED",
            "PENDING, IN_PROGRESS",
            "RESOLVED, IN_PROGRESS",
            "RESOLVED, CLOSED"
    })
    void shouldProcessAllValidLifecycleTransitions(
            TicketStatus previousStatus,
            TicketStatus newStatus) {

        EventEnvelope<TicketStatusChangedMessage> envelope = lifecycleEnvelope(
                previousStatus,
                newStatus,
                AGENT_ID);

        Message incomingMessage = message(
                objectMapper.writeValueAsString(envelope));

        assertThatCode(() -> consumer.handleTicketStatusChanged(
                incomingMessage))
                .doesNotThrowAnyException();
    }

    // LCU-06
    @Test
    void shouldPropagateMalformedJsonRejection() {

        assertRejected(
                message("{ invalid-json"));
    }

    // LCU-07
    @Test
    void shouldPropagateUnsupportedSchemaRejection() {

        String originalJson = validJson();

        String invalidJson = originalJson.replace(
                "\"schemaVersion\":1",
                "\"schemaVersion\":2");

        assertThat(invalidJson)
                .isNotEqualTo(originalJson);

        assertThatThrownBy(() -> consumer.handleTicketStatusChanged(
                message(invalidJson)))
                .isInstanceOf(
                        AmqpRejectAndDontRequeueException.class)
                .hasMessage(
                        "Unsupported event schema version: 2");
    }

    // LCU-08
    @Test
    void shouldPropagateUnexpectedEventTypeRejection() {

        String originalJson = validJson();

        String invalidJson = originalJson.replace(
                "\"eventType\":\"TICKET_STATUS_CHANGED\"",
                "\"eventType\":\"TICKET_CREATED\"");

        assertThat(invalidJson)
                .isNotEqualTo(originalJson);

        assertThatThrownBy(() -> consumer.handleTicketStatusChanged(
                message(invalidJson)))
                .isInstanceOf(
                        AmqpRejectAndDontRequeueException.class)
                .hasMessageContaining(
                        "Unexpected event type");
    }

    // LCU-09
    @Test
    void shouldPropagateUnexpectedRuntimeException() {

        EventMessageDeserializer mockedDeserializer = mock(EventMessageDeserializer.class);

        TicketStatusChangedEventConsumer mockedConsumer = new TicketStatusChangedEventConsumer(
                mockedDeserializer);

        Message incomingMessage = validMessage();

        IllegalStateException failure = new IllegalStateException(
                "Unexpected deserialization failure");

        when(mockedDeserializer.deserialize(
                incomingMessage,
                EventType.TICKET_STATUS_CHANGED,
                TicketStatusChangedMessage.class))
                .thenThrow(failure);

        assertThatThrownBy(() -> mockedConsumer.handleTicketStatusChanged(
                incomingMessage))
                .isSameAs(failure);

        verify(mockedDeserializer, times(1))
                .deserialize(
                        incomingMessage,
                        EventType.TICKET_STATUS_CHANGED,
                        TicketStatusChangedMessage.class);

        verifyNoMoreInteractions(mockedDeserializer);
    }

    // LCU-10
    @Test
    void shouldProcessRepeatedEventDelivery() {

        EventMessageDeserializer mockedDeserializer = mock(EventMessageDeserializer.class);

        TicketStatusChangedEventConsumer mockedConsumer = new TicketStatusChangedEventConsumer(
                mockedDeserializer);

        Message duplicateMessage = validMessage();

        EventEnvelope<TicketStatusChangedMessage> envelope = validEnvelope();

        when(mockedDeserializer.deserialize(
                duplicateMessage,
                EventType.TICKET_STATUS_CHANGED,
                TicketStatusChangedMessage.class))
                .thenReturn(envelope);

        assertThatCode(() -> {

            mockedConsumer.handleTicketStatusChanged(
                    duplicateMessage);

            mockedConsumer.handleTicketStatusChanged(
                    duplicateMessage);

        }).doesNotThrowAnyException();

        verify(mockedDeserializer, times(2))
                .deserialize(
                        duplicateMessage,
                        EventType.TICKET_STATUS_CHANGED,
                        TicketStatusChangedMessage.class);

        verifyNoMoreInteractions(mockedDeserializer);
    }

    // LCU-11
    @Test
    void shouldLogStructuredLifecycleEventFields(
            CapturedOutput output) {

        consumer.handleTicketStatusChanged(
                validMessage());

        assertThat(output.getAll())
                .contains(
                        "Ticket status change event processed:",
                        "eventId=" + EVENT_ID,
                        "ticketId=" + TICKET_ID,
                        "ticketNumber=" + TICKET_NUMBER,
                        "previousStatus=OPEN",
                        "newStatus=IN_PROGRESS",
                        "performedByUserId=" + PERFORMED_BY_USER_ID,
                        "assignedAgentId=" + AGENT_ID,
                        "statusHistoryId=" + STATUS_HISTORY_ID,
                        "occurredAt=" + OCCURRED_AT);
    }

    // =========================
    // Assertion helpers
    // =========================

    private void assertRejected(Message invalidMessage) {

        assertThatThrownBy(() -> consumer.handleTicketStatusChanged(
                invalidMessage))
                .isInstanceOf(
                        AmqpRejectAndDontRequeueException.class);
    }

    // =========================
    // Event fixtures
    // =========================

    private EventEnvelope<TicketStatusChangedMessage> validEnvelope() {

        return lifecycleEnvelope(
                TicketStatus.OPEN,
                TicketStatus.IN_PROGRESS,
                AGENT_ID);
    }

    private EventEnvelope<TicketStatusChangedMessage> lifecycleEnvelope(
            TicketStatus previousStatus,
            TicketStatus newStatus,
            Long assignedAgentId) {

        TicketStatusChangedMessage payload = new TicketStatusChangedMessage(
                TICKET_ID,
                TICKET_NUMBER,
                previousStatus,
                newStatus,
                PERFORMED_BY_USER_ID,
                assignedAgentId,
                STATUS_HISTORY_ID);

        return new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_STATUS_CHANGED,
                EventEnvelope.CURRENT_SCHEMA_VERSION,
                OCCURRED_AT,
                payload);
    }

    // =========================
    // Message fixtures
    // =========================

    private String validJson() {

        return objectMapper.writeValueAsString(
                validEnvelope());
    }

    private Message validMessage() {

        return message(validJson());
    }

    private Message message(String json) {

        MessageProperties properties = new MessageProperties();

        properties.setContentType(
                MessageProperties.CONTENT_TYPE_JSON);

        properties.setContentEncoding("UTF-8");

        return new Message(
                json.getBytes(StandardCharsets.UTF_8),
                properties);
    }
}
