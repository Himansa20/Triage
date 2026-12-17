
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import com.example.triage.ticket.application.IntelligentRoutingService;

import com.example.triage.ticket.application.IntelligentRoutingService.RoutingCandidate;

import com.example.triage.ticket.domain.TicketCategory;
import com.example.triage.support.ControlledAssignmentExecutor;

import com.example.triage.ticket.domain.AssignmentType;
import java.util.List;
import java.util.Objects;

import static org.mockito.Mockito.doAnswer;

public final class CandidateRankingInterceptor {

    private final IntelligentRoutingService routingService;

    private final RoutingConcurrencyCoordinator coordinator;

    public CandidateRankingInterceptor(
            IntelligentRoutingService routingService,
            RoutingConcurrencyCoordinator coordinator) {

        this.routingService = Objects.requireNonNull(
                routingService,
                "Routing service must not be null");

        this.coordinator = Objects.requireNonNull(
                coordinator,
                "Coordinator must not be null");
    }

    // CAPTURE WITHOUT SYNCHRONIZATION

    public void interceptCaptureOnly(
            TicketCategory category) {

        installInterceptor(category, false);
    }

    // CAPTURE WITH CONTROLLED SYNCHRONIZATION

    public void interceptWithSynchronization(
            TicketCategory category) {

        installInterceptor(category, true);
    }

    private void installInterceptor(
            TicketCategory category,
            boolean synchronize) {

        Objects.requireNonNull(
                category,
                "Ticket category must not be null");

        doAnswer(invocation -> {

            Worker worker = coordinator.getCurrentWorker();

            @SuppressWarnings("unchecked")
            List<RoutingCandidate> candidates = (List<RoutingCandidate>) invocation.callRealMethod();

            coordinator.captureRanking(candidates);

            if (synchronize) {

                coordinator.awaitBothRanked();

                if (worker == Worker.SECOND) {

                    coordinator
                            .awaitFirstAssignmentCompleted();
                }
            }

            return candidates;

        }).when(routingService)
                .rankCandidates(category);
    }
}
