
package com.example.triage.shared.messaging.publisher;

import com.example.triage.shared.messaging.config.RabbitMQConfig;
import com.example.triage.shared.messaging.config.RabbitMQConstants;
import com.example.triage.shared.messaging.contract.EventEnvelope;
import com.example.triage.shared.messaging.contract.EventType;
import com.example.triage.ticket.domain.TicketStatus;
import com.example.triage.ticket.messaging.contract.TicketCreatedMessage;
import com.example.triage.ticket.messaging.contract.TicketStatusChangedMessage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import java.util.concurrent.TimeUnit;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import org.springframework.test.context.ActiveProfiles;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = RabbitMQEventPublisherLiveIT.TestConfiguration.class, webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.rabbitmq.host=127.0.0.1",
        "spring.rabbitmq.port=5672",
        "spring.rabbitmq.username=guest",
        "spring.rabbitmq.password=guest",
        "spring.rabbitmq.virtual-host=triage_publisher_verify",
        "spring.rabbitmq.connection-timeout=5s",
        "spring.rabbitmq.publisher-confirm-type=correlated",
        "spring.rabbitmq.publisher-returns=true",
        "spring.rabbitmq.template.mandatory=true",
        "spring.rabbitmq.template.retry.enabled=false",
        "app.messaging.rabbitmq.enabled=true",
        "app.messaging.rabbitmq.publisher-confirm-timeout=5s"
})
@ActiveProfiles("test")
class RabbitMQEventPublisherLiveIT {

    private static final String VERIFICATION_VHOST = "triage_publisher_verify";

    private static final long RECEIVE_TIMEOUT = 5000L;

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(excludeName = {
            "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
            "org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration"
    })
    @Import({
            RabbitMQConfig.class,
            RabbitMQEventPublisher.class
    })
    static class TestConfiguration {
    }

    @Autowired
    private RabbitMQEventPublisher publisher;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private ConnectionFactory connectionFactory;

    @BeforeEach
    void setUp() {

        verifyIsolatedVirtualHost();

        // Force connection establishment and topology declaration.
        assertNotNull(
                amqpAdmin.getQueueProperties(
                        RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE));

        assertNotNull(
                amqpAdmin.getQueueProperties(
                        RabbitMQConstants.TICKET_LIFECYCLE_QUEUE));

        cleanVerificationQueues();
    }

    @AfterEach
    void tearDown() {

        verifyIsolatedVirtualHost();

        cleanVerificationQueues();
    }

    private void verifyIsolatedVirtualHost() {

        assertEquals(
                VERIFICATION_VHOST,
                connectionFactory.getVirtualHost(),
                "Live tests must use the isolated verification virtual host");
    }

    private void cleanVerificationQueues() {

        verifyIsolatedVirtualHost();

        amqpAdmin.purgeQueue(
                RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE,
                false);

        amqpAdmin.purgeQueue(
                RabbitMQConstants.TICKET_LIFECYCLE_QUEUE,
                false);

        amqpAdmin.purgeQueue(
                RabbitMQConstants.TICKET_ASSIGNMENT_DLQ,
                false);

        amqpAdmin.purgeQueue(
                RabbitMQConstants.TICKET_LIFECYCLE_DLQ,
                false);
    }

    private EventEnvelope<TicketCreatedMessage> createTicketCreatedEnvelope() {

        return EventEnvelope.create(
                EventType.TICKET_CREATED,
                Instant.now(),
                new TicketCreatedMessage(101L));
    }

    private EventEnvelope<TicketStatusChangedMessage> createStatusChangedEnvelope() {

        return EventEnvelope.create(
                EventType.TICKET_STATUS_CHANGED,
                Instant.now(),
                new TicketStatusChangedMessage(
                        101L,
                        "TKT-LIVE-101",
                        TicketStatus.OPEN,
                        TicketStatus.IN_PROGRESS,
                        5L,
                        3L,
                        201L));
    }

    @Test
    void shouldConnectToIsolatedRabbitMqVirtualHost() {

        assertEquals(
                "triage_publisher_verify",
                connectionFactory.getVirtualHost());

        assertAll(
                () -> assertNotNull(
                        amqpAdmin.getQueueProperties(
                                RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE)),

                () -> assertNotNull(
                        amqpAdmin.getQueueProperties(
                                RabbitMQConstants.TICKET_LIFECYCLE_QUEUE)),

                () -> assertNotNull(
                        amqpAdmin.getQueueProperties(
                                RabbitMQConstants.TICKET_ASSIGNMENT_DLQ)),

                () -> assertNotNull(
                        amqpAdmin.getQueueProperties(
                                RabbitMQConstants.TICKET_LIFECYCLE_DLQ)));
    }

    @Test
    void shouldInitializeActualPublisherDependencies() {

        assertAll(
                () -> assertNotNull(publisher),
                () -> assertNotNull(rabbitTemplate),
                () -> assertNotNull(objectMapper),
                () -> assertNotNull(amqpAdmin),
                () -> assertNotNull(connectionFactory));
    }

    @Test
    void shouldDeliverTicketCreatedEventToAssignmentQueue() {

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        assertDoesNotThrow(
                () -> publisher.publish(envelope));

        Message message = receiveRequiredMessage(
                RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE);

        assertEquals(
                envelope.eventId().toString(),
                message.getMessageProperties().getMessageId());

        assertNull(
                rabbitTemplate.receive(
                        RabbitMQConstants.TICKET_LIFECYCLE_QUEUE,
                        200L));
    }

    @Test
    void shouldDeliverStatusChangedEventToLifecycleQueue() {

        EventEnvelope<TicketStatusChangedMessage> envelope = createStatusChangedEnvelope();

        assertDoesNotThrow(
                () -> publisher.publish(envelope));

        Message message = receiveRequiredMessage(
                RabbitMQConstants.TICKET_LIFECYCLE_QUEUE);

        assertEquals(
                envelope.eventId().toString(),
                message.getMessageProperties().getMessageId());

        assertNull(
                rabbitTemplate.receive(
                        RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE,
                        200L));
    }

    @Test
    void shouldPreserveJsonContractThroughActualRabbitMqDelivery() {

        EventEnvelope<TicketStatusChangedMessage> envelope = createStatusChangedEnvelope();

        publisher.publish(envelope);

        Message message = receiveRequiredMessage(
                RabbitMQConstants.TICKET_LIFECYCLE_QUEUE);

        JsonNode root = objectMapper.readTree(
                message.getBody());

        JsonNode payload = root.get("payload");

        assertAll(
                () -> assertEquals(
                        envelope.eventId().toString(),
                        root.get("eventId").asText()),

                () -> assertEquals(
                        "TICKET_STATUS_CHANGED",
                        root.get("eventType").asText()),

                () -> assertEquals(
                        1,
                        root.get("schemaVersion").asInt()),

                () -> assertTrue(
                        root.get("occurredAt").isString()),

                () -> assertEquals(
                        envelope.occurredAt(),
                        Instant.parse(
                                root.get("occurredAt").asText())),

                () -> assertEquals(
                        101L,
                        payload.get("ticketId").asLong()),

                () -> assertEquals(
                        "TKT-LIVE-101",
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

    @Test
    void shouldPreserveAmqpPropertiesThroughBrokerDelivery() {

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        publisher.publish(envelope);

        Message message = receiveRequiredMessage(
                RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE);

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
                        properties.getReceivedDeliveryMode()),

                () -> assertEquals(
                        envelope.eventId().toString(),
                        properties.getMessageId()),

                () -> assertEquals(
                        "TICKET_CREATED",
                        properties.getType()),

                () -> assertEquals(
                        Integer.valueOf(1),
                        properties.getHeaders()
                                .get("schemaVersion")),

                () -> assertEquals(
                        "triage.ticket.events",
                        properties.getReceivedExchange()),

                () -> assertEquals(
                        "ticket.created",
                        properties.getReceivedRoutingKey()));
    }

    @Test
    void shouldReceiveActualCorrelatedBrokerAcknowledgement()
            throws Exception {

        String eventId = UUID.randomUUID().toString();

        MessageProperties properties = new MessageProperties();

        properties.setMessageId(eventId);

        properties.setContentType(
                MessageProperties.CONTENT_TYPE_JSON);

        properties.setDeliveryMode(
                MessageDeliveryMode.PERSISTENT);

        Message message = new Message(
                objectMapper.writeValueAsBytes(
                        new TicketCreatedMessage(101L)),
                properties);

        CorrelationData correlationData = new CorrelationData(eventId);

        rabbitTemplate.send(
                RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                RabbitMQConstants.TICKET_CREATED_ROUTING_KEY,
                message,
                correlationData);

        CorrelationData.Confirm confirmation = correlationData.getFuture().get(
                5,
                TimeUnit.SECONDS);

        assertAll(
                () -> assertTrue(
                        confirmation.isAck()),

                () -> assertNull(
                        correlationData.getReturned()));

        Message received = receiveRequiredMessage(
                RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE);

        assertEquals(
                eventId,
                received.getMessageProperties().getMessageId());
    }

    @Test
    void shouldReceiveActualMandatoryReturnForUnroutableMessage()
            throws Exception {

        String eventId = UUID.randomUUID().toString();

        MessageProperties properties = new MessageProperties();

        properties.setMessageId(eventId);

        properties.setContentType(
                MessageProperties.CONTENT_TYPE_JSON);

        Message message = new Message(
                objectMapper.writeValueAsBytes(
                        new TicketCreatedMessage(101L)),
                properties);

        CorrelationData correlationData = new CorrelationData(eventId);

        String unroutableKey = "verification.unroutable." + UUID.randomUUID();

        rabbitTemplate.send(
                RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                unroutableKey,
                message,
                correlationData);

        CorrelationData.Confirm confirmation = correlationData.getFuture().get(
                5,
                TimeUnit.SECONDS);

        assertTrue(
                confirmation.isAck());

        assertNotNull(
                correlationData.getReturned());

        assertAll(
                () -> assertEquals(
                        312,
                        correlationData.getReturned()
                                .getReplyCode()),

                () -> assertEquals(
                        "NO_ROUTE",
                        correlationData.getReturned()
                                .getReplyText()),

                () -> assertEquals(
                        unroutableKey,
                        correlationData.getReturned()
                                .getRoutingKey()),

                () -> assertEquals(
                        RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                        correlationData.getReturned()
                                .getExchange()));

        assertNull(
                rabbitTemplate.receive(
                        RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE,
                        200L));

        assertNull(
                rabbitTemplate.receive(
                        RabbitMQConstants.TICKET_LIFECYCLE_QUEUE,
                        200L));
    }

    @Test
    void shouldRejectActualUnroutableEventFromProductionPublisher() {

        verifyIsolatedVirtualHost();

        Binding binding = BindingBuilder
                .bind(new Queue(
                        RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE,
                        true))
                .to(new TopicExchange(
                        RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                        true,
                        false))
                .with(
                        RabbitMQConstants.TICKET_CREATED_ROUTING_KEY);

        EventEnvelope<TicketCreatedMessage> envelope = createTicketCreatedEnvelope();

        try {

            amqpAdmin.removeBinding(binding);

            EventPublishingException exception = assertThrows(
                    EventPublishingException.class,
                    () -> publisher.publish(envelope));

            assertAll(
                    () -> assertTrue(
                            exception.getMessage().contains(
                                    "Event was returned as unroutable")),

                    () -> assertTrue(
                            exception.getMessage().contains(
                                    envelope.eventId().toString())),

                    () -> assertTrue(
                            exception.getMessage().contains(
                                    "replyCode=312")),

                    () -> assertTrue(
                            exception.getMessage().contains(
                                    "NO_ROUTE")));

        } finally {

            amqpAdmin.declareBinding(binding);
        }

        // Verify that the original binding is restored.
        publisher.publish(envelope);

        Message received = receiveRequiredMessage(
                RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE);

        assertEquals(
                envelope.eventId().toString(),
                received.getMessageProperties().getMessageId());
    }

    private Message receiveRequiredMessage(String queueName) {

        Message message = rabbitTemplate.receive(
                queueName,
                RECEIVE_TIMEOUT);

        assertNotNull(
                message,
                "Expected message in queue: " + queueName);

        return message;
    }

    // Tests will be added below.
}
