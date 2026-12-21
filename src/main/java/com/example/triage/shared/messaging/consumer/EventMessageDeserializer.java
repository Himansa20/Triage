
package com.example.triage.shared.messaging.consumer;

import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.DeserializationFeature;
import java.util.Objects;

@Component
@ConditionalOnProperty(prefix = "app.messaging.rabbitmq", name = "enabled", havingValue = "true")
public class EventMessageDeserializer {

        private final ObjectMapper objectMapper;

        public EventMessageDeserializer(
                        ObjectMapper objectMapper) {

                this.objectMapper = Objects.requireNonNull(
                                objectMapper,
                                "ObjectMapper must not be null");
        }

        // =========================
        // Public deserialization
        // =========================

        public <T> EventEnvelope<T> deserialize(
                        Message message,
                        EventType expectedEventType,
                        Class<T> payloadType) {

                Objects.requireNonNull(
                                expectedEventType,
                                "Expected event type must not be null");

                Objects.requireNonNull(
                                payloadType,
                                "Payload type must not be null");

                validateMessage(message);

                EventEnvelope<T> envelope = readEnvelope(
                                message.getBody(),
                                expectedEventType,
                                payloadType);
                validateEnvelope(
                                envelope,
                                expectedEventType,
                                payloadType);

                return envelope;
        }

        private void validateJsonStructure(
                        JsonNode root,
                        EventType expectedEventType) {

                if (root == null || root.isNull()) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Event envelope must not be null");
                }

                if (!root.isObject()) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Event envelope must be a JSON object");
                }

                requireString(root, "eventId");

                requireString(root, "eventType");

                requireString(root, "occurredAt");

                JsonNode schemaVersion = root.get("schemaVersion");

                if (schemaVersion == null
                                || !schemaVersion.isIntegralNumber()
                                || !schemaVersion.canConvertToInt()) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Event schema version must be an integer");
                }

                JsonNode payload = root.get("payload");

                if (payload == null || !payload.isObject()) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Event payload must be a JSON object");
                }

                requirePositiveInteger(payload, "ticketId");

                if (expectedEventType == EventType.TICKET_STATUS_CHANGED) {

                        validateLifecyclePayload(payload);
                }
        }

        private void requirePositiveInteger(
                        JsonNode root,
                        String fieldName) {

                JsonNode value = root.get(fieldName);

                if (value == null
                                || !value.isIntegralNumber()
                                || !value.canConvertToLong()
                                || value.asLong() <= 0L) {

                        String message = "ticketId".equals(fieldName)
                                        ? "Ticket ID must be a positive integer"
                                        : "Event field must be a positive integer: "
                                                        + fieldName;

                        throw new AmqpRejectAndDontRequeueException(
                                        message);
                }
        }

        private void requireNullablePositiveInteger(
                        JsonNode root,
                        String fieldName) {

                JsonNode value = root.get(fieldName);

                if (value == null || value.isNull()) {

                        return;
                }

                requirePositiveInteger(
                                root,
                                fieldName);
        }

        private void validateLifecyclePayload(
                        JsonNode payload) {

                requireString(
                                payload,
                                "ticketNumber");

                requireString(
                                payload,
                                "previousStatus");

                requireString(
                                payload,
                                "newStatus");

                requirePositiveInteger(
                                payload,
                                "performedByUserId");

                requireNullablePositiveInteger(
                                payload,
                                "assignedAgentId");

                requirePositiveInteger(
                                payload,
                                "statusHistoryId");
        }

        private void requireString(
                        JsonNode root,
                        String fieldName) {

                JsonNode value = root.get(fieldName);

                if (value == null
                                || !value.isString()
                                || value.asText().isBlank()) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Event field must be a non-blank string: "
                                                        + fieldName);
                }
        }
        // =========================
        // Raw message validation
        // =========================

        private void validateMessage(
                        Message message) {

                if (message == null) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "RabbitMQ message must not be null");
                }

                byte[] body = message.getBody();

                if (body == null || body.length == 0) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "RabbitMQ message body must not be empty");
                }
        }

        // =========================
        // JSON deserialization
        // =========================

        private <T> EventEnvelope<T> readEnvelope(
                        byte[] body,
                        EventType expectedEventType,
                        Class<T> payloadType) {

                JavaType envelopeType = objectMapper
                                .getTypeFactory()
                                .constructParametricType(
                                                EventEnvelope.class,
                                                payloadType);

                try {

                        JsonNode root = objectMapper
                                        .readerFor(JsonNode.class)
                                        .with(
                                                        DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                                        .readValue(body);

                        validateJsonStructure(
                                        root,
                                        expectedEventType);

                        return objectMapper
                                        .readerFor(envelopeType)
                                        .with(
                                                        DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                                        .readValue(body);

                } catch (JacksonException exception) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Failed to deserialize event message",
                                        exception);
                }
        }

        // =========================
        // Event contract validation
        // =========================

        private <T> void validateEnvelope(
                        EventEnvelope<T> envelope,
                        EventType expectedEventType,
                        Class<T> payloadType) {

                if (envelope == null) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Event envelope must not be null");
                }

                if (envelope.schemaVersion() != EventEnvelope.CURRENT_SCHEMA_VERSION) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Unsupported event schema version: "
                                                        + envelope.schemaVersion());
                }

                if (envelope.eventType() != expectedEventType) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Unexpected event type: "
                                                        + envelope.eventType()
                                                        + ", expected: "
                                                        + expectedEventType);
                }

                if (!payloadType.isInstance(envelope.payload())) {

                        throw new AmqpRejectAndDontRequeueException(
                                        "Unexpected event payload type");
                }
        }
}
