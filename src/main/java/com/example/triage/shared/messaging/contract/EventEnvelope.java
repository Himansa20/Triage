
package com.example.triage.shared.messaging.contract;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record EventEnvelope<T>(

        UUID eventId,

        EventType eventType,

        int schemaVersion,

        Instant occurredAt,

        T payload) {

    public static final int CURRENT_SCHEMA_VERSION = 1;

    public EventEnvelope {

        Objects.requireNonNull(
                eventId,
                "Event ID must not be null");

        Objects.requireNonNull(
                eventType,
                "Event type must not be null");

        Objects.requireNonNull(
                occurredAt,
                "Event occurrence time must not be null");

        Objects.requireNonNull(
                payload,
                "Event payload must not be null");

        if (schemaVersion <= 0) {

            throw new IllegalArgumentException(
                    "Schema version must be positive");
        }
    }

    public static <T> EventEnvelope<T> create(
            EventType eventType,
            Instant occurredAt,
            T payload) {

        return new EventEnvelope<>(
                UUID.randomUUID(),
                eventType,
                CURRENT_SCHEMA_VERSION,
                occurredAt,
                payload);
    }
}
