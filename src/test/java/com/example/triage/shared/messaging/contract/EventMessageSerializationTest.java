
package com.example.triage.shared.messaging.contract;

import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.api.Test;

import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.exc.ValueInstantiationException;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class EventMessageSerializationTest {

    private static final UUID EVENT_ID = UUID.fromString(
            "550e8400-e29b-41d4-a716-446655440000");

    private static final Instant OCCURRED_AT = Instant.parse("2026-12-20T06:00:00Z");

    private static final ObjectMapper OBJECT_MAPPER = JsonMapper.builder().build();

    private static final TypeReference<EventEnvelope<TicketCreatedMessage>> CREATED_EVENT_TYPE = new TypeReference<>() {
    };

    private static final TypeReference<EventEnvelope<TicketStatusChangedMessage>> STATUS_CHANGED_EVENT_TYPE = new TypeReference<>() {
    };

    // Test fixtures

    private EventEnvelope<TicketCreatedMessage> createTicketCreatedEnvelope() {

        return new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_CREATED,
                1,
                OCCURRED_AT,
                new TicketCreatedMessage(101L));
    }

    private EventEnvelope<TicketStatusChangedMessage> createStatusChangedEnvelope(Long assignedAgentId) {

        TicketStatusChangedMessage payload = new TicketStatusChangedMessage(
                101L,
                "TKT-101",
                TicketStatus.OPEN,
                TicketStatus.IN_PROGRESS,
                5L,
                assignedAgentId,
                201L);

        return new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_STATUS_CHANGED,
                1,
                OCCURRED_AT,
                payload);
    }

    // =========================
    // JMS-01
    // =========================

    @Test
    void shouldSerializeTicketCreatedEnvelope() {

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        String json = OBJECT_MAPPER.writeValueAsString(envelope);

        JsonNode root = OBJECT_MAPPER.readTree(json);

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

                () -> assertEquals(5, root.size()),

                () -> assertEquals(
                        1,
                        root.get("payload").size()));
    }

    // =========================
    // JMS-02
    // =========================

    @Test
    void shouldDeserializeTicketCreatedEnvelope() {

        String json = """
                {
                  "eventId": "550e8400-e29b-41d4-a716-446655440000",
                  "eventType": "TICKET_CREATED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-20T06:00:00Z",
                  "payload": {
                    "ticketId": 101
                  }
                }
                """;

        EventEnvelope<TicketCreatedMessage> envelope = OBJECT_MAPPER.readValue(
                json,
                CREATED_EVENT_TYPE);

        assertAll(
                () -> assertEquals(
                        EVENT_ID,
                        envelope.eventId()),

                () -> assertEquals(
                        EventType.TICKET_CREATED,
                        envelope.eventType()),

                () -> assertEquals(
                        1,
                        envelope.schemaVersion()),

                () -> assertEquals(
                        OCCURRED_AT,
                        envelope.occurredAt()),

                () -> assertInstanceOf(
                        TicketCreatedMessage.class,
                        envelope.payload()),

                () -> assertEquals(
                        101L,
                        envelope.payload().ticketId()));
    }

    // =========================
    // JMS-03
    // =========================

    @Test
    void shouldSerializeTicketStatusChangedEnvelope() {

        EventEnvelope<TicketStatusChangedMessage> envelope = createStatusChangedEnvelope(3L);

        String json = OBJECT_MAPPER.writeValueAsString(envelope);

        JsonNode root = OBJECT_MAPPER.readTree(json);
        JsonNode payload = root.get("payload");

        assertAll(
                () -> assertEquals(
                        "TICKET_STATUS_CHANGED",
                        root.get("eventType").asText()),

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

                () -> assertFalse(payload.has("reason")),

                () -> assertEquals(7, payload.size()));
    }

    // =========================
    // JMS-04
    // =========================

    @Test
    void shouldDeserializeTicketStatusChangedEnvelope() {

        String json = """
                {
                  "eventId": "550e8400-e29b-41d4-a716-446655440000",
                  "eventType": "TICKET_STATUS_CHANGED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-20T06:00:00Z",
                  "payload": {
                    "ticketId": 101,
                    "ticketNumber": "TKT-101",
                    "previousStatus": "OPEN",
                    "newStatus": "IN_PROGRESS",
                    "performedByUserId": 5,
                    "assignedAgentId": 3,
                    "statusHistoryId": 201
                  }
                }
                """;

        EventEnvelope<TicketStatusChangedMessage> envelope = OBJECT_MAPPER.readValue(
                json,
                STATUS_CHANGED_EVENT_TYPE);

        TicketStatusChangedMessage payload = envelope.payload();

        assertAll(
                () -> assertEquals(
                        EVENT_ID,
                        envelope.eventId()),

                () -> assertEquals(
                        EventType.TICKET_STATUS_CHANGED,
                        envelope.eventType()),

                () -> assertEquals(
                        1,
                        envelope.schemaVersion()),

                () -> assertEquals(
                        OCCURRED_AT,
                        envelope.occurredAt()),

                () -> assertInstanceOf(
                        TicketStatusChangedMessage.class,
                        payload),

                () -> assertEquals(
                        101L,
                        payload.ticketId()),

                () -> assertEquals(
                        "TKT-101",
                        payload.ticketNumber()),

                () -> assertEquals(
                        TicketStatus.OPEN,
                        payload.previousStatus()),

                () -> assertEquals(
                        TicketStatus.IN_PROGRESS,
                        payload.newStatus()),

                () -> assertEquals(
                        5L,
                        payload.performedByUserId()),

                () -> assertEquals(
                        3L,
                        payload.assignedAgentId()),

                () -> assertEquals(
                        201L,
                        payload.statusHistoryId()));
    }

    // =========================
    // JMS-05
    // =========================

    @Test
    void shouldPreserveEventIdAndSchemaVersion() {

        EventEnvelope<TicketCreatedMessage> original = new EventEnvelope<>(
                UUID.randomUUID(),
                EventType.TICKET_CREATED,
                2,
                OCCURRED_AT,
                new TicketCreatedMessage(101L));

        String json = OBJECT_MAPPER.writeValueAsString(original);

        EventEnvelope<TicketCreatedMessage> restored = OBJECT_MAPPER.readValue(
                json,
                CREATED_EVENT_TYPE);

        assertAll(
                () -> assertEquals(
                        original.eventId(),
                        restored.eventId()),

                () -> assertEquals(
                        original.schemaVersion(),
                        restored.schemaVersion()),

                () -> assertEquals(
                        original,
                        restored));
    }

    // =========================
    // JMS-06
    // =========================

    @Test
    void shouldPreserveInstantTimestampPrecision() {

        Instant preciseTimestamp = Instant.parse(
                "2026-12-20T06:00:00.123456789Z");

        EventEnvelope<TicketCreatedMessage> original = new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_CREATED,
                1,
                preciseTimestamp,
                new TicketCreatedMessage(101L));

        String json = OBJECT_MAPPER.writeValueAsString(original);

        EventEnvelope<TicketCreatedMessage> restored = OBJECT_MAPPER.readValue(
                json,
                CREATED_EVENT_TYPE);

        assertAll(
                () -> assertEquals(
                        preciseTimestamp,
                        restored.occurredAt()),

                () -> assertEquals(
                        preciseTimestamp.getNano(),
                        restored.occurredAt().getNano()),

                () -> assertEquals(
                        original,
                        restored));
    }

    // =========================
    // JMS-07
    // =========================

    @Test
    void shouldPreserveNullAssignedAgentId() {

        EventEnvelope<TicketStatusChangedMessage> original = createStatusChangedEnvelope(null);

        String json = OBJECT_MAPPER.writeValueAsString(original);

        JsonNode root = OBJECT_MAPPER.readTree(json);
        JsonNode payload = root.get("payload");

        EventEnvelope<TicketStatusChangedMessage> restored = OBJECT_MAPPER.readValue(
                json,
                STATUS_CHANGED_EVENT_TYPE);

        assertAll(
                () -> assertTrue(
                        payload.has("assignedAgentId")),

                () -> assertTrue(
                        payload.get("assignedAgentId").isNull()),

                () -> assertNull(
                        restored.payload().assignedAgentId()),

                () -> assertEquals(
                        original,
                        restored));
    }

    // =========================
    // JMS-08
    // =========================

    @Test
    void shouldRejectInvalidPayloadDuringDeserialization() {

        String invalidCreatedJson = """
                {
                  "eventId": "550e8400-e29b-41d4-a716-446655440000",
                  "eventType": "TICKET_CREATED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-20T06:00:00Z",
                  "payload": {
                    "ticketId": -1
                  }
                }
                """;

        ValueInstantiationException createdException = assertThrows(
                ValueInstantiationException.class,
                () -> OBJECT_MAPPER.readValue(
                        invalidCreatedJson,
                        CREATED_EVENT_TYPE));

        assertInstanceOf(
                IllegalArgumentException.class,
                createdException.getCause());

        assertEquals(
                "Ticket ID must be positive",
                createdException.getCause().getMessage());

        String invalidLifecycleJson = """
                {
                  "eventId": "550e8400-e29b-41d4-a716-446655440000",
                  "eventType": "TICKET_STATUS_CHANGED",
                  "schemaVersion": 1,
                  "occurredAt": "2026-12-20T06:00:00Z",
                  "payload": {
                    "ticketId": 101,
                    "ticketNumber": "TKT-101",
                    "previousStatus": "OPEN",
                    "newStatus": "CLOSED",
                    "performedByUserId": 5,
                    "assignedAgentId": 3,
                    "statusHistoryId": 201
                  }
                }
                """;

        ValueInstantiationException lifecycleException = assertThrows(
                ValueInstantiationException.class,
                () -> OBJECT_MAPPER.readValue(
                        invalidLifecycleJson,
                        STATUS_CHANGED_EVENT_TYPE));

        assertInstanceOf(
                IllegalArgumentException.class,
                lifecycleException.getCause());

        assertEquals(
                "Invalid lifecycle message transition from OPEN to CLOSED",
                lifecycleException.getCause().getMessage());
    }
}
