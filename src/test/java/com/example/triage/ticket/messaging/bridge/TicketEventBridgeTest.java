
package com.example.triage.ticket.messaging.bridge;

import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.shared.messaging.publisher.EventPublishingException;
import com.example.triage.shared.messaging.publisher.RabbitMQEventPublisher;

import com.example.triage.ticket.application.event.TicketCreatedEvent;
import com.example.triage.ticket.application.event.TicketStatusChangedEvent;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TicketEventBridgeTest {

    private static final Instant EVENT_OCCURRED_AT = Instant.parse("2026-12-20T10:30:00.123456789Z");

    private static final LocalDateTime HISTORY_OCCURRED_AT = LocalDateTime.of(
            2026, 12, 20, 16, 0, 0);

    private static final Long TICKET_ID = 101L;

    private static final String TICKET_NUMBER = "TKT-101";

    private static final Long PERFORMED_BY_USER_ID = 5L;

    private static final Long ASSIGNED_AGENT_ID = 3L;

    private static final Long STATUS_HISTORY_ID = 201L;

    private static final String STATUS_CHANGE_REASON = "Customer issue is being investigated";

    private RabbitMQEventPublisher eventPublisher;

    private TicketEventBridge bridge;

    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {

        eventPublisher = mock(RabbitMQEventPublisher.class);

        bridge = new TicketEventBridge(eventPublisher);

        objectMapper = JsonMapper.builder().build();
    }

    // =========================================
    // Constructor and input validation
    // =========================================

    // BRG-01
    @Test
    void shouldRejectNullPublisher() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new TicketEventBridge(null));

        assertEquals(
                "RabbitMQ event publisher must not be null",
                exception.getMessage());
    }

    // BRG-02
    @Test
    void shouldRejectNullTicketCreatedEvent() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> bridge.handleTicketCreated(null));

        assertEquals(
                "Ticket created event must not be null",
                exception.getMessage());

        verifyNoInteractions(eventPublisher);
    }

    // BRG-03
    @Test
    void shouldRejectNullTicketStatusChangedEvent() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> bridge.handleTicketStatusChanged(null));

        assertEquals(
                "Ticket status changed event must not be null",
                exception.getMessage());

        verifyNoInteractions(eventPublisher);
    }

    // =========================================
    // Ticket creation event mapping
    // =========================================

    // BRG-04
    @Test
    void shouldPublishTicketCreatedEventExactlyOnce() {

        bridge.handleTicketCreated(
                createTicketCreatedEvent());

        verify(eventPublisher, times(1))
                .publish(any(EventEnvelope.class));

        verifyNoMoreInteractions(eventPublisher);
    }

    // BRG-05
    @Test
    void shouldUseCorrectTicketCreatedEventType() {

        bridge.handleTicketCreated(
                createTicketCreatedEvent());

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EventType.TICKET_CREATED,
                envelope.eventType());
    }

    // BRG-06
    @Test
    void shouldMapTicketIdToCreatedMessage() {

        bridge.handleTicketCreated(
                createTicketCreatedEvent());

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        TicketCreatedMessage payload = assertInstanceOf(
                TicketCreatedMessage.class,
                envelope.payload());

        assertEquals(
                TICKET_ID,
                payload.ticketId());
    }

    // BRG-07
    @Test
    void shouldPreserveTicketCreatedOccurrenceTime() {

        bridge.handleTicketCreated(
                createTicketCreatedEvent());

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EVENT_OCCURRED_AT,
                envelope.occurredAt());

        assertEquals(
                EVENT_OCCURRED_AT.getNano(),
                envelope.occurredAt().getNano());
    }

    // BRG-08
    @Test
    void shouldGenerateEventIdForTicketCreatedEvent() {

        bridge.handleTicketCreated(
                createTicketCreatedEvent());

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertNotNull(envelope.eventId());

        assertEquals(
                4,
                envelope.eventId().version());
    }

    // BRG-09
    @Test
    void shouldUseCurrentSchemaVersionForTicketCreatedEvent() {

        bridge.handleTicketCreated(
                createTicketCreatedEvent());

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EventEnvelope.CURRENT_SCHEMA_VERSION,
                envelope.schemaVersion());

        assertEquals(
                1,
                envelope.schemaVersion());
    }

    // BRG-10
    @Test
    void shouldGenerateDistinctIdsForSeparateEvents() {

        TicketCreatedEvent firstEvent = createTicketCreatedEvent();

        TicketCreatedEvent secondEvent = createTicketCreatedEvent();

        bridge.handleTicketCreated(firstEvent);
        bridge.handleTicketCreated(secondEvent);

        ArgumentCaptor<EventEnvelope> captor = ArgumentCaptor.forClass(EventEnvelope.class);

        verify(eventPublisher, times(2))
                .publish(captor.capture());

        EventEnvelope<?> firstEnvelope = captor.getAllValues().get(0);

        EventEnvelope<?> secondEnvelope = captor.getAllValues().get(1);

        assertNotNull(firstEnvelope.eventId());
        assertNotNull(secondEnvelope.eventId());

        assertNotEquals(
                firstEnvelope.eventId(),
                secondEnvelope.eventId());

        assertEquals(
                firstEnvelope.payload(),
                secondEnvelope.payload());

        verifyNoMoreInteractions(eventPublisher);
    }

    // =========================================
    // Ticket status changed event mapping
    // =========================================

    // BRG-11
    @Test
    void shouldPublishTicketStatusChangedEventExactlyOnce() {

        bridge.handleTicketStatusChanged(
                createTicketStatusChangedEvent(
                        ASSIGNED_AGENT_ID));

        verify(eventPublisher, times(1))
                .publish(any(EventEnvelope.class));

        verifyNoMoreInteractions(eventPublisher);
    }

    // BRG-12
    @Test
    void shouldUseCorrectTicketStatusChangedEventType() {

        bridge.handleTicketStatusChanged(
                createTicketStatusChangedEvent(
                        ASSIGNED_AGENT_ID));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EventType.TICKET_STATUS_CHANGED,
                envelope.eventType());
    }

    // BRG-13
    @Test
    void shouldMapAllTicketStatusChangedPayloadFields() {

        bridge.handleTicketStatusChanged(
                createTicketStatusChangedEvent(
                        ASSIGNED_AGENT_ID));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        TicketStatusChangedMessage payload = assertInstanceOf(
                TicketStatusChangedMessage.class,
                envelope.payload());

        assertAll(
                () -> assertEquals(
                        TICKET_ID,
                        payload.ticketId()),

                () -> assertEquals(
                        TICKET_NUMBER,
                        payload.ticketNumber()),

                () -> assertEquals(
                        TicketStatus.OPEN,
                        payload.previousStatus()),

                () -> assertEquals(
                        TicketStatus.IN_PROGRESS,
                        payload.newStatus()),

                () -> assertEquals(
                        PERFORMED_BY_USER_ID,
                        payload.performedByUserId()),

                () -> assertEquals(
                        ASSIGNED_AGENT_ID,
                        payload.assignedAgentId()),

                () -> assertEquals(
                        STATUS_HISTORY_ID,
                        payload.statusHistoryId()));
    }

    // BRG-14
    @Test
    void shouldPreserveNullAssignedAgentId() {

        bridge.handleTicketStatusChanged(
                createTicketStatusChangedEvent(null));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        TicketStatusChangedMessage payload = assertInstanceOf(
                TicketStatusChangedMessage.class,
                envelope.payload());

        assertNull(payload.assignedAgentId());

        assertEquals(
                TICKET_ID,
                payload.ticketId());
    }

    // BRG-15
    @Test
    void shouldPreserveStatusChangedEventInstant() {

        TicketStatusChangedEvent event = createTicketStatusChangedEvent(
                ASSIGNED_AGENT_ID);

        bridge.handleTicketStatusChanged(event);

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EVENT_OCCURRED_AT,
                envelope.occurredAt());

        assertEquals(
                event.eventOccurredAt(),
                envelope.occurredAt());

        assertEquals(
                EVENT_OCCURRED_AT.getNano(),
                envelope.occurredAt().getNano());
    }

    // BRG-16
    @Test
    void shouldGenerateEventIdForStatusChangedEvent() {

        bridge.handleTicketStatusChanged(
                createTicketStatusChangedEvent(
                        ASSIGNED_AGENT_ID));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertNotNull(envelope.eventId());

        assertEquals(
                4,
                envelope.eventId().version());
    }

    // BRG-17
    @Test
    void shouldUseCurrentSchemaVersionForStatusChangedEvent() {

        bridge.handleTicketStatusChanged(
                createTicketStatusChangedEvent(
                        ASSIGNED_AGENT_ID));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EventEnvelope.CURRENT_SCHEMA_VERSION,
                envelope.schemaVersion());

        assertEquals(
                1,
                envelope.schemaVersion());
    }

    // BRG-18
    @Test
    void shouldExcludeInternalReasonAndHistoryTimeFromWirePayload() {

        bridge.handleTicketStatusChanged(
                createTicketStatusChangedEvent(
                        ASSIGNED_AGENT_ID));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        byte[] serializedEnvelope = objectMapper.writeValueAsBytes(envelope);

        JsonNode root = objectMapper.readTree(serializedEnvelope);

        JsonNode payload = root.get("payload");

        assertNotNull(payload);

        assertEquals(5, root.size());

        assertEquals(7, payload.size());

        assertFalse(root.has("reason"));

        assertFalse(payload.has("reason"));

        assertFalse(payload.has("occurredAt"));

        assertFalse(payload.has("eventOccurredAt"));

        assertFalse(root.has("eventOccurredAt"));

        assertFalse(
                root.toString()
                        .contains(STATUS_CHANGE_REASON));

        assertEquals(
                EVENT_OCCURRED_AT,
                Instant.parse(
                        root.get("occurredAt").asText()));
    }

    // =========================================
    // Publishing failure handling
    // =========================================

    // BRG-19
    @Test
    void shouldHandleTicketCreatedPublishingFailure() {

        doThrow(
                new EventPublishingException(
                        "Simulated broker publishing failure"))

                .when(eventPublisher)
                .publish(any(EventEnvelope.class));

        assertDoesNotThrow(
                () -> bridge.handleTicketCreated(
                        createTicketCreatedEvent()));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EventType.TICKET_CREATED,
                envelope.eventType());
    }

    // BRG-20
    @Test
    void shouldHandleStatusChangedPublishingFailure() {

        doThrow(
                new EventPublishingException(
                        "Simulated broker publishing failure"))

                .when(eventPublisher)
                .publish(any(EventEnvelope.class));

        assertDoesNotThrow(
                () -> bridge.handleTicketStatusChanged(
                        createTicketStatusChangedEvent(
                                ASSIGNED_AGENT_ID)));

        EventEnvelope<?> envelope = capturePublishedEnvelope();

        assertEquals(
                EventType.TICKET_STATUS_CHANGED,
                envelope.eventType());
    }

    // BRG-21
    @Test
    void shouldNotRetryFailedPublishingAutomatically() {

        doThrow(
                new EventPublishingException(
                        "Simulated confirmation timeout"))

                .when(eventPublisher)
                .publish(any(EventEnvelope.class));

        assertDoesNotThrow(
                () -> bridge.handleTicketCreated(
                        createTicketCreatedEvent()));

        verify(eventPublisher, times(1))
                .publish(any(EventEnvelope.class));

        verifyNoMoreInteractions(eventPublisher);
    }

    // BRG-22
    @Test
    void shouldHandleUnexpectedPublisherRuntimeException() {

        doThrow(
                new IllegalStateException(
                        "Simulated unexpected publisher failure"))

                .when(eventPublisher)
                .publish(any(EventEnvelope.class));

        assertDoesNotThrow(
                () -> bridge.handleTicketStatusChanged(
                        createTicketStatusChangedEvent(
                                ASSIGNED_AGENT_ID)));

        verify(eventPublisher, times(1))
                .publish(any(EventEnvelope.class));

        verifyNoMoreInteractions(eventPublisher);
    }

    // =========================================
    // Test fixtures and helpers
    // =========================================

    private TicketCreatedEvent createTicketCreatedEvent() {

        return new TicketCreatedEvent(
                TICKET_ID,
                EVENT_OCCURRED_AT);
    }

    private TicketStatusChangedEvent createTicketStatusChangedEvent(
            Long assignedAgentId) {

        return new TicketStatusChangedEvent(
                TICKET_ID,
                TICKET_NUMBER,
                TicketStatus.OPEN,
                TicketStatus.IN_PROGRESS,
                PERFORMED_BY_USER_ID,
                assignedAgentId,
                STATUS_HISTORY_ID,
                STATUS_CHANGE_REASON,
                HISTORY_OCCURRED_AT,
                EVENT_OCCURRED_AT);
    }

    private EventEnvelope<?> capturePublishedEnvelope() {

        ArgumentCaptor<EventEnvelope> captor = ArgumentCaptor.forClass(EventEnvelope.class);

        verify(eventPublisher, times(1))
                .publish(captor.capture());

        verifyNoMoreInteractions(eventPublisher);

        return captor.getValue();
    }
}
