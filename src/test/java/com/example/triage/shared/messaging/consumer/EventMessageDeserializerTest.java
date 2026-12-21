
package com.example.triage.shared.messaging.consumer;

import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventMessageDeserializerTest {

        private static final UUID EVENT_ID = UUID.fromString(
                        "550e8400-e29b-41d4-a716-446655440000");

        private static final Instant OCCURRED_AT = Instant.parse(
                        "2026-12-21T10:30:00.123456789Z");

        private static final Long TICKET_ID = 101L;

        private static final String VALID_JSON = """
                        {
                          "eventId": "550e8400-e29b-41d4-a716-446655440000",
                          "eventType": "TICKET_CREATED",
                          "schemaVersion": 1,
                          "occurredAt": "2026-12-21T10:30:00.123456789Z",
                          "payload": {
                            "ticketId": 101
                          }
                        }
                        """;
        private static final String VALID_LIFECYCLE_JSON = """
                        {
                          "eventId": "550e8400-e29b-41d4-a716-446655440000",
                          "eventType": "TICKET_STATUS_CHANGED",
                          "schemaVersion": 1,
                          "occurredAt": "2026-12-21T10:30:00.123456789Z",
                          "payload": {
                            "ticketId": 101,
                            "ticketNumber": "TKT-101",
                            "previousStatus": "OPEN",
                            "newStatus": "IN_PROGRESS",
                            "performedByUserId": 201,
                            "assignedAgentId": 301,
                            "statusHistoryId": 401
                          }
                        }
                        """;
        private EventMessageDeserializer deserializer;

        @BeforeEach
        void setUp() {

                deserializer = new EventMessageDeserializer(
                                JsonMapper.builder().build());
        }

        // DES-01
        @Test
        void shouldRejectNullObjectMapper() {

                assertThatThrownBy(() -> new EventMessageDeserializer(null))
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage("ObjectMapper must not be null");
        }

        // DES-02
        @Test
        void shouldRejectNullExpectedEventType() {

                assertThatThrownBy(() -> deserializer.deserialize(
                                message(VALID_JSON),
                                null,
                                TicketCreatedMessage.class))
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage(
                                                "Expected event type must not be null");
        }

        // DES-03
        @Test
        void shouldRejectNullPayloadClass() {

                assertThatThrownBy(() -> deserializer.deserialize(
                                message(VALID_JSON),
                                EventType.TICKET_CREATED,
                                null))
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage("Payload type must not be null");
        }

        // DES-04
        @Test
        void shouldRejectNullMessage() {

                assertThatThrownBy(() -> deserializer.deserialize(
                                null,
                                EventType.TICKET_CREATED,
                                TicketCreatedMessage.class))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class)
                                .hasMessage(
                                                "RabbitMQ message must not be null");
        }

        // DES-05
        @Test
        void shouldRejectEmptyBody() {

                assertThatThrownBy(() -> deserialize(""))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class)
                                .hasMessage(
                                                "RabbitMQ message body must not be empty");
        }

        // DES-06
        @Test
        void shouldRejectWhitespaceOnlyBody() {

                assertRejected("   \n\t");
        }

        // DES-07
        @Test
        void shouldRejectMalformedJson() {

                assertRejected("{ invalid-json");
        }

        // DES-08
        @Test
        void shouldRejectJsonNull() {

                assertThatThrownBy(() -> deserialize("null"))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class)
                                .hasMessage("Event envelope must not be null");
        }

        // DES-09
        @Test
        void shouldRejectJsonArray() {

                assertRejected("[]");
        }

        // DES-10
        @Test
        void shouldRejectMissingEventId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"eventId\": \""
                                                                + EVENT_ID
                                                                + "\",",
                                                ""));
        }

        // DES-11
        @Test
        void shouldRejectInvalidEventId() {

                assertRejected(
                                VALID_JSON.replace(
                                                EVENT_ID.toString(),
                                                "invalid-uuid"));
        }

        // DES-12
        @Test
        void shouldRejectMissingEventType() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"eventType\": \"TICKET_CREATED\",",
                                                ""));
        }

        // DES-13
        @Test
        void shouldRejectUnknownEventType() {

                assertRejected(
                                VALID_JSON.replace(
                                                "TICKET_CREATED",
                                                "UNKNOWN_EVENT"));
        }

        // DES-14
        @Test
        void shouldRejectUnexpectedEventType() {

                String json = VALID_JSON.replace(
                                "TICKET_CREATED",
                                "TICKET_STATUS_CHANGED");

                assertThatThrownBy(() -> deserialize(json))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class)
                                .hasMessageContaining("Unexpected event type");
        }

        // DES-15
        @Test
        void shouldRejectMissingSchemaVersion() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"schemaVersion\": 1,",
                                                ""));
        }

        // DES-16
        @Test
        void shouldRejectZeroSchemaVersion() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"schemaVersion\": 1",
                                                "\"schemaVersion\": 0"));
        }

        // DES-17
        @Test
        void shouldRejectNegativeSchemaVersion() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"schemaVersion\": 1",
                                                "\"schemaVersion\": -1"));
        }

        // DES-18
        @Test
        void shouldRejectUnsupportedSchemaVersion() {

                String json = VALID_JSON.replace(
                                "\"schemaVersion\": 1",
                                "\"schemaVersion\": 2");

                assertThatThrownBy(() -> deserialize(json))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class)
                                .hasMessage(
                                                "Unsupported event schema version: 2");
        }

        // DES-19
        @Test
        void shouldRejectMissingOccurrenceTime() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"occurredAt\": \""
                                                                + OCCURRED_AT
                                                                + "\",",
                                                ""));
        }

        // DES-20
        @Test
        void shouldRejectInvalidOccurrenceTime() {

                assertRejected(
                                VALID_JSON.replace(
                                                OCCURRED_AT.toString(),
                                                "invalid-timestamp"));
        }

        // DES-21
        @Test
        void shouldRejectNullPayload() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"payload\": {\n"
                                                                + "    \"ticketId\": 101\n"
                                                                + "  }",
                                                "\"payload\": null"));
        }

        // DES-22
        @Test
        void shouldRejectMissingTicketId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                ""));
        }

        // DES-23
        @Test
        void shouldRejectZeroTicketId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": 0"));
        }

        // DES-24
        @Test
        void shouldRejectNegativeTicketId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": -1"));
        }

        // DES-25
        @Test
        void shouldRejectTrailingJsonTokens() {

                assertRejected(VALID_JSON + "{}");
        }

        // DES-26
        @Test
        void shouldDeserializeValidTypedEnvelope() {

                EventEnvelope<TicketCreatedMessage> envelope = deserialize(VALID_JSON);

                assertThat(envelope).isNotNull();

                assertThat(envelope.eventId())
                                .isEqualTo(EVENT_ID);

                assertThat(envelope.eventType())
                                .isEqualTo(EventType.TICKET_CREATED);

                assertThat(envelope.schemaVersion())
                                .isEqualTo(
                                                EventEnvelope.CURRENT_SCHEMA_VERSION);

                assertThat(envelope.occurredAt())
                                .isEqualTo(OCCURRED_AT);

                assertThat(envelope.payload())
                                .isInstanceOf(TicketCreatedMessage.class);

                assertThat(envelope.payload().ticketId())
                                .isEqualTo(TICKET_ID);
        }

        // DES-27
        @Test
        void shouldRejectStringTicketId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": \"101\""));
        }

        // DES-28
        @Test
        void shouldRejectFractionalTicketId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": 101.9"));
        }

        // DES-29
        @Test
        void shouldRejectFloatingPointTicketId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": 101.0"));
        }

        // DES-30
        @Test
        void shouldRejectBooleanTicketId() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": true"));
        }

        // DES-31
        @Test
        void shouldRejectTicketIdOutsideLongRange() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": 9223372036854775808"));
        }

        // DES-32
        @Test
        void shouldRejectStringSchemaVersion() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"schemaVersion\": 1",
                                                "\"schemaVersion\": \"1\""));
        }

        // DES-33
        @Test
        void shouldRejectFractionalSchemaVersion() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"schemaVersion\": 1",
                                                "\"schemaVersion\": 1.5"));
        }

        // DES-34
        @Test
        void shouldRejectFloatingPointSchemaVersion() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"schemaVersion\": 1",
                                                "\"schemaVersion\": 1.0"));
        }

        // DES-35
        @Test
        void shouldRejectSchemaVersionOutsideIntegerRange() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"schemaVersion\": 1",
                                                "\"schemaVersion\": 2147483648"));
        }

        // DES-36
        @Test
        void shouldRejectNumericEventType() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"eventType\": \"TICKET_CREATED\"",
                                                "\"eventType\": 0"));
        }

        // DES-37
        @Test
        void shouldRejectNumericOccurrenceTime() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"occurredAt\": \"" + OCCURRED_AT + "\"",
                                                "\"occurredAt\": 1766304000"));
        }

        // DES-38
        @Test
        void shouldRejectArrayPayload() {

                assertRejected(
                                VALID_JSON.replace(
                                                "\"payload\": {\n"
                                                                + "    \"ticketId\": 101\n"
                                                                + "  }",
                                                "\"payload\": []"));
        }

        // LDES-01
        @Test
        void shouldDeserializeValidLifecycleEnvelope() {

                EventEnvelope<TicketStatusChangedMessage> envelope = deserializeLifecycle(VALID_LIFECYCLE_JSON);

                assertThat(envelope).isNotNull();

                assertThat(envelope.eventId())
                                .isEqualTo(EVENT_ID);

                assertThat(envelope.eventType())
                                .isEqualTo(EventType.TICKET_STATUS_CHANGED);

                assertThat(envelope.schemaVersion())
                                .isEqualTo(EventEnvelope.CURRENT_SCHEMA_VERSION);

                assertThat(envelope.occurredAt())
                                .isEqualTo(OCCURRED_AT);

                TicketStatusChangedMessage payload = envelope.payload();

                assertThat(payload).isNotNull();

                assertThat(payload.ticketId()).isEqualTo(101L);

                assertThat(payload.ticketNumber()).isEqualTo("TKT-101");

                assertThat(payload.previousStatus())
                                .isEqualTo(TicketStatus.OPEN);

                assertThat(payload.newStatus())
                                .isEqualTo(TicketStatus.IN_PROGRESS);

                assertThat(payload.performedByUserId()).isEqualTo(201L);

                assertThat(payload.assignedAgentId()).isEqualTo(301L);

                assertThat(payload.statusHistoryId()).isEqualTo(401L);
        }

        // LDES-02
        @ParameterizedTest
        @CsvSource({
                        "OPEN, IN_PROGRESS",
                        "IN_PROGRESS, PENDING",
                        "IN_PROGRESS, RESOLVED",
                        "PENDING, IN_PROGRESS",
                        "RESOLVED, IN_PROGRESS",
                        "RESOLVED, CLOSED"
        })
        void shouldAcceptValidLifecycleTransitions(
                        TicketStatus previousStatus,
                        TicketStatus newStatus) {

                String json = VALID_LIFECYCLE_JSON
                                .replace(
                                                "\"previousStatus\": \"OPEN\"",
                                                "\"previousStatus\": \""
                                                                + previousStatus.name() + "\"")
                                .replace(
                                                "\"newStatus\": \"IN_PROGRESS\"",
                                                "\"newStatus\": \""
                                                                + newStatus.name() + "\"");

                TicketStatusChangedMessage payload = deserializeLifecycle(json).payload();

                assertThat(payload.previousStatus())
                                .isEqualTo(previousStatus);

                assertThat(payload.newStatus())
                                .isEqualTo(newStatus);
        }

        // LDES-03
        @Test
        void shouldAcceptNullAssignedAgentId() {

                String json = VALID_LIFECYCLE_JSON.replace(
                                "\"assignedAgentId\": 301",
                                "\"assignedAgentId\": null");

                assertThat(json)
                                .isNotEqualTo(VALID_LIFECYCLE_JSON);

                TicketStatusChangedMessage payload = deserializeLifecycle(json).payload();

                assertThat(payload.assignedAgentId()).isNull();
        }

        // LDES-04
        @Test
        void shouldAcceptMissingAssignedAgentId() {

                String json = VALID_LIFECYCLE_JSON.replace(
                                "\"assignedAgentId\": 301,",
                                "");

                assertThat(json)
                                .isNotEqualTo(VALID_LIFECYCLE_JSON);

                TicketStatusChangedMessage payload = deserializeLifecycle(json).payload();

                assertThat(payload.assignedAgentId()).isNull();
        }

        // LDES-05
        @ParameterizedTest
        @CsvSource({
                        "ticketId, 101",
                        "performedByUserId, 201",
                        "statusHistoryId, 401"
        })
        void shouldRejectMissingRequiredLifecycleIds(
                        String fieldName,
                        String originalValue) {

                String field = "\"" + fieldName + "\": "
                                + originalValue;

                String json;

                if ("statusHistoryId".equals(fieldName)) {

                        json = VALID_LIFECYCLE_JSON.replace(
                                        ",\n    " + field,
                                        "");

                } else {

                        json = VALID_LIFECYCLE_JSON.replace(
                                        field + ",",
                                        "");
                }

                assertLifecycleRejected(json);
        }

        // LDES-06
        @ParameterizedTest
        @CsvSource({
                        "ticketId, 101",
                        "performedByUserId, 201",
                        "statusHistoryId, 401"
        })
        void shouldRejectNullRequiredLifecycleIds(
                        String fieldName,
                        String originalValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                originalValue,
                                                "null"));
        }

        // LDES-07
        @ParameterizedTest
        @CsvSource({
                        "ticketId, 101, 0",
                        "ticketId, 101, -1",
                        "performedByUserId, 201, 0",
                        "performedByUserId, 201, -1",
                        "assignedAgentId, 301, 0",
                        "assignedAgentId, 301, -1",
                        "statusHistoryId, 401, 0",
                        "statusHistoryId, 401, -1"
        })
        void shouldRejectNonPositiveLifecycleIds(
                        String fieldName,
                        String originalValue,
                        String invalidValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                originalValue,
                                                invalidValue));
        }

        // LDES-08
        @ParameterizedTest
        @CsvSource({
                        "ticketId, 101",
                        "performedByUserId, 201",
                        "assignedAgentId, 301",
                        "statusHistoryId, 401"
        })
        void shouldRejectStringLifecycleIds(
                        String fieldName,
                        String originalValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                originalValue,
                                                "\"" + originalValue + "\""));
        }

        // LDES-09
        @ParameterizedTest
        @CsvSource({
                        "ticketId, 101, 101.9",
                        "ticketId, 101, 101.0",
                        "performedByUserId, 201, 201.9",
                        "performedByUserId, 201, 201.0",
                        "assignedAgentId, 301, 301.9",
                        "assignedAgentId, 301, 301.0",
                        "statusHistoryId, 401, 401.9",
                        "statusHistoryId, 401, 401.0"
        })
        void shouldRejectDecimalLifecycleIds(
                        String fieldName,
                        String originalValue,
                        String invalidValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                originalValue,
                                                invalidValue));
        }

        // LDES-10
        @ParameterizedTest
        @CsvSource({
                        "ticketId, 101",
                        "performedByUserId, 201",
                        "assignedAgentId, 301",
                        "statusHistoryId, 401"
        })
        void shouldRejectBooleanLifecycleIds(
                        String fieldName,
                        String originalValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                originalValue,
                                                "true"));
        }

        // LDES-11
        @ParameterizedTest
        @CsvSource({
                        "ticketId, 101",
                        "performedByUserId, 201",
                        "assignedAgentId, 301",
                        "statusHistoryId, 401"
        })
        void shouldRejectLifecycleIdsOutsideLongRange(
                        String fieldName,
                        String originalValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                originalValue,
                                                "9223372036854775808"));
        }

        // LDES-12
        @Test
        void shouldAcceptMaximumLongLifecycleIds() {

                String json = VALID_LIFECYCLE_JSON
                                .replace(
                                                "\"ticketId\": 101",
                                                "\"ticketId\": " + Long.MAX_VALUE)
                                .replace(
                                                "\"performedByUserId\": 201",
                                                "\"performedByUserId\": " + Long.MAX_VALUE)
                                .replace(
                                                "\"assignedAgentId\": 301",
                                                "\"assignedAgentId\": " + Long.MAX_VALUE)
                                .replace(
                                                "\"statusHistoryId\": 401",
                                                "\"statusHistoryId\": " + Long.MAX_VALUE);

                TicketStatusChangedMessage payload = deserializeLifecycle(json).payload();

                assertThat(payload.ticketId())
                                .isEqualTo(Long.MAX_VALUE);

                assertThat(payload.performedByUserId())
                                .isEqualTo(Long.MAX_VALUE);

                assertThat(payload.assignedAgentId())
                                .isEqualTo(Long.MAX_VALUE);

                assertThat(payload.statusHistoryId())
                                .isEqualTo(Long.MAX_VALUE);
        }

        // LDES-13
        @ParameterizedTest
        @CsvSource({
                        "ticketNumber, TKT-101",
                        "previousStatus, OPEN",
                        "newStatus, IN_PROGRESS"
        })
        void shouldRejectMissingLifecycleStringFields(
                        String fieldName,
                        String originalValue) {

                String json = VALID_LIFECYCLE_JSON.replace(
                                "\"" + fieldName + "\": \""
                                                + originalValue + "\",",
                                "");

                assertLifecycleRejected(json);
        }

        // LDES-14
        @ParameterizedTest
        @CsvSource({
                        "ticketNumber, TKT-101, null",
                        "ticketNumber, TKT-101, 123",
                        "ticketNumber, TKT-101, true",
                        "ticketNumber, TKT-101, '\"\"'",
                        "ticketNumber, TKT-101, '\"   \"'",
                        "previousStatus, OPEN, null",
                        "previousStatus, OPEN, 0",
                        "previousStatus, OPEN, true",
                        "previousStatus, OPEN, '\"\"'",
                        "previousStatus, OPEN, '\"   \"'",
                        "newStatus, IN_PROGRESS, null",
                        "newStatus, IN_PROGRESS, 1",
                        "newStatus, IN_PROGRESS, true",
                        "newStatus, IN_PROGRESS, '\"\"'",
                        "newStatus, IN_PROGRESS, '\"   \"'"
        })
        void shouldRejectInvalidLifecycleStringFields(
                        String fieldName,
                        String originalValue,
                        String invalidValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                "\"" + originalValue + "\"",
                                                invalidValue));
        }

        // LDES-15
        @ParameterizedTest
        @CsvSource({
                        "previousStatus, OPEN",
                        "newStatus, IN_PROGRESS"
        })
        void shouldRejectUnknownLifecycleStatuses(
                        String fieldName,
                        String originalValue) {

                assertLifecycleRejected(
                                replaceLifecycleValue(
                                                fieldName,
                                                "\"" + originalValue + "\"",
                                                "\"UNKNOWN_STATUS\""));
        }

        // LDES-16
        @ParameterizedTest
        @CsvSource({
                        "OPEN, PENDING",
                        "OPEN, RESOLVED",
                        "OPEN, CLOSED",
                        "IN_PROGRESS, OPEN",
                        "IN_PROGRESS, CLOSED",
                        "PENDING, OPEN",
                        "PENDING, RESOLVED",
                        "PENDING, CLOSED",
                        "RESOLVED, OPEN",
                        "RESOLVED, PENDING",
                        "CLOSED, OPEN",
                        "CLOSED, IN_PROGRESS",
                        "CLOSED, PENDING",
                        "CLOSED, RESOLVED"
        })
        void shouldRejectInvalidLifecycleTransitions(
                        TicketStatus previousStatus,
                        TicketStatus newStatus) {

                String json = VALID_LIFECYCLE_JSON
                                .replace(
                                                "\"previousStatus\": \"OPEN\"",
                                                "\"previousStatus\": \""
                                                                + previousStatus.name() + "\"")
                                .replace(
                                                "\"newStatus\": \"IN_PROGRESS\"",
                                                "\"newStatus\": \""
                                                                + newStatus.name() + "\"");

                assertLifecycleRejected(json);
        }

        // LDES-17
        @ParameterizedTest
        @CsvSource({
                        "OPEN, OPEN",
                        "IN_PROGRESS, IN_PROGRESS",
                        "PENDING, PENDING",
                        "RESOLVED, RESOLVED",
                        "CLOSED, CLOSED"
        })
        void shouldRejectSameStatusLifecycleTransitions(
                        TicketStatus previousStatus,
                        TicketStatus newStatus) {

                String json = VALID_LIFECYCLE_JSON
                                .replace(
                                                "\"previousStatus\": \"OPEN\"",
                                                "\"previousStatus\": \""
                                                                + previousStatus.name() + "\"")
                                .replace(
                                                "\"newStatus\": \"IN_PROGRESS\"",
                                                "\"newStatus\": \""
                                                                + newStatus.name() + "\"");

                assertLifecycleRejected(json);
        }

        // LDES-18
        @Test
        void shouldRejectUnexpectedLifecycleEventType() {

                String json = VALID_LIFECYCLE_JSON.replace(
                                "\"eventType\": \"TICKET_STATUS_CHANGED\"",
                                "\"eventType\": \"TICKET_CREATED\"");

                assertThat(json)
                                .isNotEqualTo(VALID_LIFECYCLE_JSON);

                assertThatThrownBy(() -> deserializeLifecycle(json))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class)
                                .hasMessageContaining("Unexpected event type");
        }

        // LDES-19
        @Test
        void shouldRejectUnsupportedLifecycleSchemaVersion() {

                String json = VALID_LIFECYCLE_JSON.replace(
                                "\"schemaVersion\": 1",
                                "\"schemaVersion\": 2");

                assertThat(json)
                                .isNotEqualTo(VALID_LIFECYCLE_JSON);

                assertThatThrownBy(() -> deserializeLifecycle(json))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class)
                                .hasMessage(
                                                "Unsupported event schema version: 2");
        }

        // =========================
        // Test helpers
        // =========================

        private EventEnvelope<TicketCreatedMessage> deserialize(
                        String json) {

                return deserializer.deserialize(
                                message(json),
                                EventType.TICKET_CREATED,
                                TicketCreatedMessage.class);
        }

        private void assertRejected(String json) {

                assertThat(json).isNotEqualTo(VALID_JSON);

                assertThatThrownBy(() -> deserialize(json))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class);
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

        private EventEnvelope<TicketStatusChangedMessage> deserializeLifecycle(String json) {

                return deserializer.deserialize(
                                message(json),
                                EventType.TICKET_STATUS_CHANGED,
                                TicketStatusChangedMessage.class);
        }

        private void assertLifecycleRejected(String json) {

                assertThat(json)
                                .isNotEqualTo(VALID_LIFECYCLE_JSON);

                assertThatThrownBy(() -> deserializeLifecycle(json))
                                .isInstanceOf(
                                                AmqpRejectAndDontRequeueException.class);
        }

        private String replaceLifecycleValue(
                        String fieldName,
                        String originalValue,
                        String replacementValue) {

                String original = "\"" + fieldName + "\": "
                                + originalValue;

                String replacement = "\"" + fieldName + "\": "
                                + replacementValue;

                assertThat(VALID_LIFECYCLE_JSON)
                                .contains(original);

                String json = VALID_LIFECYCLE_JSON.replace(
                                original,
                                replacement);

                assertThat(json)
                                .isNotEqualTo(VALID_LIFECYCLE_JSON);

                return json;
        }
}
