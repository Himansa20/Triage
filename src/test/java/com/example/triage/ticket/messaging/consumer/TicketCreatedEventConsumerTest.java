
package com.example.triage.ticket.messaging.consumer;

import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;

import com.example.triage.ticket.api.dto.TicketAssignmentResponse;
import com.example.triage.ticket.application.TicketAssignmentService;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class TicketCreatedEventConsumerTest {

    private static final Long TICKET_ID = 101L;

    private static final Long AGENT_ID = 201L;

    private static final Instant OCCURRED_AT = Instant.parse("2026-12-21T10:30:00Z");

    private JsonMapper objectMapper;

    private EventMessageDeserializer deserializer;

    private TicketAssignmentService assignmentService;

    private TicketCreatedEventConsumer consumer;

    @BeforeEach
    void setUp() {

        objectMapper = JsonMapper.builder().build();

        deserializer = new EventMessageDeserializer(objectMapper);

        assignmentService = mock(TicketAssignmentService.class);

        consumer = new TicketCreatedEventConsumer(
                deserializer,
                assignmentService);
    }

    // CON-01
    @Test
    void shouldRejectNullDeserializer() {

        assertThatThrownBy(() -> new TicketCreatedEventConsumer(
                null,
                assignmentService))
                .isInstanceOf(NullPointerException.class)
                .hasMessage(
                        "EventMessageDeserializer must not be null");
    }

    // CON-02
    @Test
    void shouldRejectNullAssignmentService() {

        assertThatThrownBy(() -> new TicketCreatedEventConsumer(
                deserializer,
                null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage(
                        "TicketAssignmentService must not be null");
    }

    // CON-03
    @Test
    void shouldProcessSuccessfulAutomaticAssignment() {

        TicketAssignmentResponse response = changedResponse();

        when(assignmentService.autoAssign(
                TICKET_ID,
                null))
                .thenReturn(response);

        assertThatCode(() -> consumer.handleTicketCreated(validMessage()))
                .doesNotThrowAnyException();

        verifySingleAssignmentInvocation();
    }

    // CON-04
    @Test
    void shouldCompleteWhenTicketAlreadyAssigned() {

        assertSuccessfulNoChange(
                "Ticket is already assigned");
    }

    // CON-05
    @Test
    void shouldCompleteWhenNoEligibleAgentAvailable() {

        assertSuccessfulNoChange(
                "No eligible agent available");
    }

    // CON-06
    @Test
    void shouldCompleteWhenNoAgentHasRemainingCapacity() {

        assertSuccessfulNoChange(
                "No eligible agent with remaining capacity available");
    }

    // CON-07
    @Test
    void shouldRejectMalformedJsonWithoutAssignment() {

        assertRejectedWithoutAssignment(
                message("{ invalid-json"));
    }

    // CON-08
    @Test
    void shouldRejectUnsupportedSchemaWithoutAssignment() {

        String json = validJson().replace(
                "\"schemaVersion\":1",
                "\"schemaVersion\":2");

        assertRejectedWithoutAssignment(message(json));
    }

    // CON-09
    @Test
    void shouldRejectUnexpectedEventTypeWithoutAssignment() {

        String json = validJson().replace(
                "TICKET_CREATED",
                "TICKET_STATUS_CHANGED");

        assertRejectedWithoutAssignment(message(json));
    }

    // CON-10
    @Test
    void shouldRejectInvalidTicketIdWithoutAssignment() {

        String json = validJson().replace(
                "\"ticketId\":101",
                "\"ticketId\":0");

        assertRejectedWithoutAssignment(message(json));
    }

    // CON-11
    @Test
    void shouldPropagateTicketNotFoundException() {

        ResponseStatusException failure = new ResponseStatusException(
                HttpStatus.NOT_FOUND,
                "Ticket not found");

        assertProcessingFailurePropagated(failure);
    }

    // CON-12
    @Test
    void shouldPropagateNonAssignableTicketException() {

        ResponseStatusException failure = new ResponseStatusException(
                HttpStatus.CONFLICT,
                "Ticket is not assignable");

        assertProcessingFailurePropagated(failure);
    }

    // CON-13
    @Test
    void shouldPropagateUnexpectedProcessingException() {

        IllegalStateException failure = new IllegalStateException(
                "Unexpected assignment failure");

        assertProcessingFailurePropagated(failure);
    }

    // CON-14
    @Test
    void shouldDelegateDuplicateDeliveryToAssignmentService() {

        Message duplicateMessage = validMessage();

        TicketAssignmentResponse firstResponse = changedResponse();

        TicketAssignmentResponse secondResponse = unchangedResponse(
                "Ticket is already assigned");

        when(assignmentService.autoAssign(
                TICKET_ID,
                null))
                .thenReturn(
                        firstResponse,
                        secondResponse);

        assertThatCode(() -> {

            consumer.handleTicketCreated(
                    duplicateMessage);

            consumer.handleTicketCreated(
                    duplicateMessage);

        }).doesNotThrowAnyException();

        verify(assignmentService, times(2))
                .autoAssign(TICKET_ID, null);

        verifyNoMoreInteractions(assignmentService);
    }

    // =========================
    // Response fixtures
    // =========================

    private TicketAssignmentResponse changedResponse() {

        TicketAssignmentResponse response = mock(TicketAssignmentResponse.class);

        when(response.changed())
                .thenReturn(true);

        when(response.assignedAgentId())
                .thenReturn(AGENT_ID);

        return response;
    }

    private TicketAssignmentResponse unchangedResponse(
            String reason) {

        TicketAssignmentResponse response = mock(TicketAssignmentResponse.class);

        when(response.changed())
                .thenReturn(false);

        when(response.message())
                .thenReturn(reason);

        return response;
    }

    // =========================
    // Assertion helpers
    // =========================

    private void assertSuccessfulNoChange(
            String reason) {

        TicketAssignmentResponse response = unchangedResponse(reason);

        when(assignmentService.autoAssign(
                TICKET_ID,
                null))
                .thenReturn(response);

        assertThatCode(() -> consumer.handleTicketCreated(validMessage()))
                .doesNotThrowAnyException();

        verifySingleAssignmentInvocation();
    }

    private void assertRejectedWithoutAssignment(
            Message invalidMessage) {

        assertThatThrownBy(() -> consumer.handleTicketCreated(
                invalidMessage))
                .isInstanceOf(
                        AmqpRejectAndDontRequeueException.class);

        verifyNoInteractions(assignmentService);
    }

    private void assertProcessingFailurePropagated(
            RuntimeException failure) {

        when(assignmentService.autoAssign(
                TICKET_ID,
                null))
                .thenThrow(failure);

        assertThatThrownBy(() -> consumer.handleTicketCreated(validMessage()))
                .isSameAs(failure);

        verifySingleAssignmentInvocation();
    }

    private void verifySingleAssignmentInvocation() {

        verify(assignmentService, times(1))
                .autoAssign(TICKET_ID, null);

        verifyNoMoreInteractions(assignmentService);
    }

    // =========================
    // Message fixtures
    // =========================

    private String validJson() {

        EventEnvelope<TicketCreatedMessage> envelope = EventEnvelope.create(
                EventType.TICKET_CREATED,
                OCCURRED_AT,
                new TicketCreatedMessage(TICKET_ID));

        return objectMapper.writeValueAsString(envelope);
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
