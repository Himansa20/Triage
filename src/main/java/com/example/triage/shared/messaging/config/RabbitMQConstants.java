
package com.example.triage.shared.messaging.config;

public final class RabbitMQConstants {

    private RabbitMQConstants() {
    }

    // Exchanges

    public static final String TICKET_EVENTS_EXCHANGE = "triage.ticket.events";

    public static final String TICKET_DEAD_LETTER_EXCHANGE = "triage.ticket.dlx";

    // Main queues

    public static final String TICKET_ASSIGNMENT_QUEUE = "triage.ticket.assignment.queue";

    public static final String TICKET_LIFECYCLE_QUEUE = "triage.ticket.lifecycle.queue";

    // Dead-letter queues

    public static final String TICKET_ASSIGNMENT_DLQ = "triage.ticket.assignment.dlq";

    public static final String TICKET_LIFECYCLE_DLQ = "triage.ticket.lifecycle.dlq";

    // Event routing keys

    public static final String TICKET_CREATED_ROUTING_KEY = "ticket.created";

    public static final String TICKET_STATUS_CHANGED_ROUTING_KEY = "ticket.status.changed";

    // Dead-letter routing keys

    public static final String TICKET_ASSIGNMENT_FAILED_ROUTING_KEY = "ticket.assignment.failed";

    public static final String TICKET_LIFECYCLE_FAILED_ROUTING_KEY = "ticket.lifecycle.failed";
}
