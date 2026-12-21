
package com.example.triage.ticket.messaging.bridge;

import com.example.triage.shared.messaging.config.RabbitMQConfig;
import com.example.triage.shared.messaging.consumer.EventMessageDeserializer;
import com.example.triage.shared.messaging.publisher.RabbitMQEventPublisher;

import com.example.triage.ticket.application.TicketAssignmentService;
import com.example.triage.ticket.application.event.TicketCreatedEventListener;
import com.example.triage.ticket.messaging.consumer.TicketCreatedEventConsumer;
import com.example.triage.ticket.messaging.consumer.TicketStatusChangedEventConsumer;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class MessagingActivationTest {

        private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()

                        .withInitializer(context -> context.getBeanFactory()
                                        .setConversionService(
                                                        ApplicationConversionService
                                                                        .getSharedInstance()))

                        .withUserConfiguration(
                                        RabbitMQConfig.class,
                                        RabbitMQEventPublisher.class,
                                        TicketEventBridge.class,
                                        EventMessageDeserializer.class,
                                        TicketCreatedEventConsumer.class,
                                        TicketStatusChangedEventConsumer.class,
                                        TicketCreatedEventListener.class)

                        .withBean(
                                        RabbitTemplate.class,
                                        () -> mock(RabbitTemplate.class))

                        .withBean(
                                        ObjectMapper.class,
                                        () -> mock(ObjectMapper.class))

                        .withBean(
                                        TicketAssignmentService.class,
                                        () -> mock(TicketAssignmentService.class));

        // ACT-01
        @Test
        void shouldActivateRabbitMQComponentsWhenEnabled() {

                contextRunner
                                .withPropertyValues(
                                                "app.messaging.rabbitmq.enabled=true")
                                .run(context -> {

                                        assertThat(context).hasNotFailed();

                                        assertThat(context)
                                                        .hasSingleBean(RabbitMQConfig.class)
                                                        .hasSingleBean(RabbitMQEventPublisher.class)
                                                        .hasSingleBean(TicketEventBridge.class)
                                                        .hasSingleBean(EventMessageDeserializer.class)
                                                        .hasSingleBean(TicketCreatedEventConsumer.class)
                                                        .hasSingleBean(TicketStatusChangedEventConsumer.class)
                                                        .doesNotHaveBean(TicketCreatedEventListener.class);
                                });
        }

        // ACT-02
        @Test
        void shouldActivateLegacyListenerWhenDisabled() {

                contextRunner
                                .withPropertyValues(
                                                "app.messaging.rabbitmq.enabled=false")
                                .run(context -> {

                                        assertThat(context).hasNotFailed();

                                        assertThat(context)
                                                        .doesNotHaveBean(RabbitMQConfig.class)
                                                        .doesNotHaveBean(RabbitMQEventPublisher.class)
                                                        .doesNotHaveBean(TicketEventBridge.class)
                                                        .doesNotHaveBean(EventMessageDeserializer.class)
                                                        .doesNotHaveBean(TicketCreatedEventConsumer.class)
                                                        .doesNotHaveBean(TicketStatusChangedEventConsumer.class)
                                                        .hasSingleBean(TicketCreatedEventListener.class);
                                });
        }

        // ACT-03
        @Test
        void shouldActivateLegacyListenerWhenPropertyMissing() {

                contextRunner.run(context -> {

                        assertThat(context).hasNotFailed();

                        assertThat(context)
                                        .doesNotHaveBean(RabbitMQConfig.class)
                                        .doesNotHaveBean(RabbitMQEventPublisher.class)
                                        .doesNotHaveBean(TicketEventBridge.class)
                                        .doesNotHaveBean(EventMessageDeserializer.class)
                                        .doesNotHaveBean(TicketCreatedEventConsumer.class)
                                        .doesNotHaveBean(TicketStatusChangedEventConsumer.class)
                                        .hasSingleBean(TicketCreatedEventListener.class);
                });
        }

        // ACT-04
        @Test
        void shouldUseOnlyRabbitMQProcessingPathWhenEnabled() {

                contextRunner
                                .withPropertyValues(
                                                "app.messaging.rabbitmq.enabled=true")
                                .run(context -> {

                                        assertThat(context).hasNotFailed();

                                        boolean bridgeActive = context.getBeansOfType(
                                                        TicketEventBridge.class)
                                                        .size() == 1;

                                        boolean consumerActive = context.getBeansOfType(
                                                        TicketCreatedEventConsumer.class)
                                                        .size() == 1;

                                        boolean lifecycleConsumerActive = context.getBeansOfType(
                                                        TicketStatusChangedEventConsumer.class)
                                                        .size() == 1;

                                        boolean legacyActive = context.getBeansOfType(
                                                        TicketCreatedEventListener.class)
                                                        .size() == 1;

                                        assertThat(bridgeActive).isTrue();
                                        assertThat(consumerActive).isTrue();
                                        assertThat(lifecycleConsumerActive).isTrue();
                                        assertThat(legacyActive).isFalse();

                                        assertThat(bridgeActive ^ legacyActive)
                                                        .isTrue();

                                        assertThat(consumerActive ^ legacyActive)
                                                        .isTrue();

                                        assertThat(lifecycleConsumerActive)
                                                        .isEqualTo(consumerActive);
                                });
        }

        // ACT-05
        @Test
        void shouldUseOnlyLegacyProcessingPathWhenDisabled() {

                contextRunner
                                .withPropertyValues(
                                                "app.messaging.rabbitmq.enabled=false")
                                .run(context -> {

                                        assertThat(context).hasNotFailed();

                                        boolean bridgeActive = context.getBeansOfType(
                                                        TicketEventBridge.class)
                                                        .size() == 1;

                                        boolean consumerActive = context.getBeansOfType(
                                                        TicketCreatedEventConsumer.class)
                                                        .size() == 1;

                                        boolean lifecycleConsumerActive = context.getBeansOfType(
                                                        TicketStatusChangedEventConsumer.class)
                                                        .size() == 1;

                                        boolean legacyActive = context.getBeansOfType(
                                                        TicketCreatedEventListener.class)
                                                        .size() == 1;

                                        assertThat(bridgeActive).isFalse();
                                        assertThat(consumerActive).isFalse();
                                        assertThat(lifecycleConsumerActive).isFalse();
                                        assertThat(legacyActive).isTrue();

                                        assertThat(bridgeActive ^ legacyActive)
                                                        .isTrue();

                                        assertThat(consumerActive ^ legacyActive)
                                                        .isTrue();

                                        assertThat(lifecycleConsumerActive)
                                                        .isEqualTo(consumerActive);
                                });
        }
}
