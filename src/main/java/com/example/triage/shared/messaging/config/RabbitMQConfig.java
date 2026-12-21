
package com.example.triage.shared.messaging.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "app.messaging.rabbitmq", name = "enabled", havingValue = "true")
public class RabbitMQConfig {

    // Exchanges
    @Bean
    public TopicExchange ticketEventsExchange() {

        return new TopicExchange(
                RabbitMQConstants.TICKET_EVENTS_EXCHANGE,
                true,
                false);
    }

    @Bean
    public DirectExchange ticketDeadLetterExchange() {

        return new DirectExchange(
                RabbitMQConstants.TICKET_DEAD_LETTER_EXCHANGE,
                true,
                false);
    }
    // Main queues

    @Bean
    public Queue ticketAssignmentQueue() {

        return QueueBuilder
                .durable(
                        RabbitMQConstants.TICKET_ASSIGNMENT_QUEUE)
                .deadLetterExchange(
                        RabbitMQConstants.TICKET_DEAD_LETTER_EXCHANGE)
                .deadLetterRoutingKey(
                        RabbitMQConstants.TICKET_ASSIGNMENT_FAILED_ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue ticketLifecycleQueue() {

        return QueueBuilder
                .durable(
                        RabbitMQConstants.TICKET_LIFECYCLE_QUEUE)
                .deadLetterExchange(
                        RabbitMQConstants.TICKET_DEAD_LETTER_EXCHANGE)
                .deadLetterRoutingKey(
                        RabbitMQConstants.TICKET_LIFECYCLE_FAILED_ROUTING_KEY)
                .build();
    }

    // Dead letter queues

    @Bean
    public Queue ticketAssignmentDeadLetterQueue() {

        return QueueBuilder
                .durable(
                        RabbitMQConstants.TICKET_ASSIGNMENT_DLQ)
                .build();
    }

    @Bean
    public Queue ticketLifecycleDeadLetterQueue() {

        return QueueBuilder
                .durable(
                        RabbitMQConstants.TICKET_LIFECYCLE_DLQ)
                .build();
    }

    // Main bindings

    @Bean
    public Binding ticketAssignmentBinding(
            @Qualifier("ticketAssignmentQueue") Queue queue,
            @Qualifier("ticketEventsExchange") TopicExchange exchange) {

        return BindingBuilder
                .bind(queue)
                .to(exchange)
                .with(
                        RabbitMQConstants.TICKET_CREATED_ROUTING_KEY);
    }

    @Bean
    public Binding ticketLifecycleBinding(
            @Qualifier("ticketLifecycleQueue") Queue queue,
            @Qualifier("ticketEventsExchange") TopicExchange exchange) {

        return BindingBuilder
                .bind(queue)
                .to(exchange)
                .with(
                        RabbitMQConstants.TICKET_STATUS_CHANGED_ROUTING_KEY);
    }

    // Dead-letter bindings

    @Bean
    public Binding ticketAssignmentDeadLetterBinding(
            @Qualifier("ticketAssignmentDeadLetterQueue") Queue queue,
            @Qualifier("ticketDeadLetterExchange") DirectExchange exchange) {

        return BindingBuilder
                .bind(queue)
                .to(exchange)
                .with(
                        RabbitMQConstants.TICKET_ASSIGNMENT_FAILED_ROUTING_KEY);
    }

    @Bean
    public Binding ticketLifecycleDeadLetterBinding(
            @Qualifier("ticketLifecycleDeadLetterQueue") Queue queue,
            @Qualifier("ticketDeadLetterExchange") DirectExchange exchange) {

        return BindingBuilder
                .bind(queue)
                .to(exchange)
                .with(
                        RabbitMQConstants.TICKET_LIFECYCLE_FAILED_ROUTING_KEY);
    }
}
