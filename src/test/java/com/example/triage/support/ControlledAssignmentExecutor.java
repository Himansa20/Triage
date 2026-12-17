
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import com.example.triage.ticket.application.TicketAssignmentService;

import com.example.triage.ticket.api.dto.TicketAssignmentResponse;

import com.example.triage.ticket.domain.AssignmentType;

import java.util.Objects;
import java.util.concurrent.Future;

public final class ControlledAssignmentExecutor {

    private final TicketAssignmentService assignmentService;

    private final RoutingConcurrencyCoordinator coordinator;

    public ControlledAssignmentExecutor(
            TicketAssignmentService assignmentService,
            RoutingConcurrencyCoordinator coordinator) {

        this.assignmentService = Objects.requireNonNull(
                assignmentService,
                "Assignment service must not be null");

        this.coordinator = Objects.requireNonNull(
                coordinator,
                "Coordinator must not be null");
    }

    // FIRST WORKER EXECUTION

    public Future<TicketAssignmentResponse> submitFirst(
            Long ticketId,
            Long expectedAgentId) {

        validateId(ticketId, "Ticket ID");
        validateId(expectedAgentId, "Expected agent ID");

        return coordinator.submit(
                Worker.FIRST,
                () -> {

                    TicketAssignmentResponse response = assignmentService.autoAssign(
                            ticketId,
                            null);

                    validateSuccessfulAssignment(
                            response,
                            ticketId,
                            expectedAgentId);

                    // autoAssign() has returned after
                    // its assignment transaction committed.

                    coordinator
                            .signalFirstAssignmentCompleted();

                    return response;
                });
    }

    // SECOND WORKER EXECUTION

    public Future<TicketAssignmentResponse> submitSecond(
            Long ticketId) {

        validateId(ticketId, "Ticket ID");

        return coordinator.submit(
                Worker.SECOND,
                () -> assignmentService.autoAssign(
                        ticketId,
                        null));
    }

    // FIRST ASSIGNMENT VALIDATION

    private void validateSuccessfulAssignment(
            TicketAssignmentResponse response,
            Long expectedTicketId,
            Long expectedAgentId) {

        Objects.requireNonNull(
                response,
                "Assignment response must not be null");

        if (!Objects.equals(
                response.ticketId(),
                expectedTicketId)) {

            throw new IllegalStateException(
                    "Unexpected ticket ID in assignment response");
        }

        if (!response.assigned()
                || !response.changed()) {

            throw new IllegalStateException(
                    "First worker did not perform "
                            + "a successful assignment: "
                            + response.message());
        }

        if (!Objects.equals(
                response.assignedAgentId(),
                expectedAgentId)) {

            throw new IllegalStateException(
                    "First worker assigned an unexpected agent. "
                            + "Expected: " + expectedAgentId
                            + ", Actual: "
                            + response.assignedAgentId());
        }

        if (response.assignmentType() != AssignmentType.AUTOMATIC) {

            throw new IllegalStateException(
                    "Expected AUTOMATIC assignment type");
        }
    }

    // INPUT VALIDATION

    private void validateId(
            Long id,
            String fieldName) {

        if (id == null || id <= 0) {

            throw new IllegalArgumentException(
                    fieldName + " must be greater than zero");
        }
    }
}
