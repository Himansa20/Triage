
package com.example.triage.support;

import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;
import com.example.triage.ticket.application.IntelligentRoutingService;

import java.util.Objects;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

public final class CapacityRevalidationInterceptor {

    private final IntelligentRoutingService routingService;

    private final RoutingConcurrencyCoordinator coordinator;

    private final CandidateAttemptTracker tracker;

    public CapacityRevalidationInterceptor(
            IntelligentRoutingService routingService,
            RoutingConcurrencyCoordinator coordinator,
            CandidateAttemptTracker tracker) {

        this.routingService = Objects.requireNonNull(
                routingService,
                "Routing service must not be null");

        this.coordinator = Objects.requireNonNull(
                coordinator,
                "Coordinator must not be null");

        this.tracker = Objects.requireNonNull(
                tracker,
                "Attempt tracker must not be null");
    }

    // INTERCEPT REAL CAPACITY REVALIDATION

    public void interceptCapacityChecks() {

        doAnswer(invocation -> {

            Worker worker = coordinator.getCurrentWorker();

            AgentProfile agent = invocation.getArgument(0);

            boolean remainingCapacity = (Boolean) invocation.callRealMethod();

            tracker.recordAttempt(
                    worker,
                    agent.getId(),
                    remainingCapacity);

            return remainingCapacity;

        }).when(routingService)
                .hasRemainingCapacity(any(AgentProfile.class));
    }
}
