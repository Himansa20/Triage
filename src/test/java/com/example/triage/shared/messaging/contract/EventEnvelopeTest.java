
package com.example.triage.shared.messaging.contract;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class EventEnvelopeTest {

    private static final UUID EVENT_ID = UUID.fromString(
            "550e8400-e29b-41d4-a716-446655440000");

    private static final Instant OCCURRED_AT = Instant.parse("2026-12-20T06:00:00Z");

    private static final String PAYLOAD = "test-payload";

    // EE-01
    @Test
    void shouldCreateValidEventEnvelope() {

        EventEnvelope<String> envelope = new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_CREATED,
                1,
                OCCURRED_AT,
                PAYLOAD);

        assertAll(
                () -> assertEquals(EVENT_ID, envelope.eventId()),
                () -> assertEquals(
                        EventType.TICKET_CREATED,
                        envelope.eventType()),
                () -> assertEquals(1, envelope.schemaVersion()),
                () -> assertEquals(
                        OCCURRED_AT,
                        envelope.occurredAt()),
                () -> assertEquals(PAYLOAD, envelope.payload()));
    }

    // EE-02
    @Test
    void shouldCreateEnvelopeUsingFactoryMethod() {

        EventEnvelope<String> envelope = EventEnvelope.create(
                EventType.TICKET_CREATED,
                OCCURRED_AT,
                PAYLOAD);

        assertAll(
                () -> assertNotNull(envelope.eventId()),
                () -> assertEquals(
                        EventType.TICKET_CREATED,
                        envelope.eventType()),
                () -> assertEquals(
                        EventEnvelope.CURRENT_SCHEMA_VERSION,
                        envelope.schemaVersion()),
                () -> assertEquals(
                        OCCURRED_AT,
                        envelope.occurredAt()),
                () -> assertEquals(PAYLOAD, envelope.payload()));
    }

    // EE-03
    @Test
    void shouldGenerateDifferentEventIds() {

        EventEnvelope<String> first = EventEnvelope.create(
                EventType.TICKET_CREATED,
                OCCURRED_AT,
                PAYLOAD);

        EventEnvelope<String> second = EventEnvelope.create(
                EventType.TICKET_CREATED,
                OCCURRED_AT,
                PAYLOAD);

        assertNotEquals(first.eventId(), second.eventId());
    }

    // EE-04
    @Test
    void shouldRejectNullEventId() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new EventEnvelope<>(
                        null,
                        EventType.TICKET_CREATED,
                        1,
                        OCCURRED_AT,
                        PAYLOAD));

        assertEquals(
                "Event ID must not be null",
                exception.getMessage());
    }

    // EE-05
    @Test
    void shouldRejectNullEventType() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new EventEnvelope<>(
                        EVENT_ID,
                        null,
                        1,
                        OCCURRED_AT,
                        PAYLOAD));

        assertEquals(
                "Event type must not be null",
                exception.getMessage());
    }

    // EE-06
    @Test
    void shouldRejectNullOccurrenceTime() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new EventEnvelope<>(
                        EVENT_ID,
                        EventType.TICKET_CREATED,
                        1,
                        null,
                        PAYLOAD));

        assertEquals(
                "Event occurrence time must not be null",
                exception.getMessage());
    }

    // EE-07
    @Test
    void shouldRejectNullPayload() {

        NullPointerException exception = assertThrows(
                NullPointerException.class,
                () -> new EventEnvelope<>(
                        EVENT_ID,
                        EventType.TICKET_CREATED,
                        1,
                        OCCURRED_AT,
                        null));

        assertEquals(
                "Event payload must not be null",
                exception.getMessage());
    }

    // EE-08
    @Test
    void shouldRejectZeroSchemaVersion() {

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> new EventEnvelope<>(
                        EVENT_ID,
                        EventType.TICKET_CREATED,
                        0,
                        OCCURRED_AT,
                        PAYLOAD));

        assertEquals(
                "Schema version must be positive",
                exception.getMessage());
    }

    // EE-09
    @Test
    void shouldRejectNegativeSchemaVersion() {

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> new EventEnvelope<>(
                        EVENT_ID,
                        EventType.TICKET_CREATED,
                        -1,
                        OCCURRED_AT,
                        PAYLOAD));

        assertEquals(
                "Schema version must be positive",
                exception.getMessage());
    }

    // EE-10
    @Test
    void shouldAcceptFuturePositiveSchemaVersion() {

        EventEnvelope<String> envelope = new EventEnvelope<>(
                EVENT_ID,
                EventType.TICKET_CREATED,
                2,
                OCCURRED_AT,
                PAYLOAD);

        assertEquals(2, envelope.schemaVersion());
    }
}
