
package com.example.triage.ticket.domain;

import java.util.List;

public enum TicketStatus {

    OPEN,
    IN_PROGRESS,
    PENDING,
    RESOLVED,
    CLOSED;

    private static final List<TicketStatus> ACTIVE_STATUSES = List.of(
            OPEN,
            IN_PROGRESS,
            PENDING);

    public static List<TicketStatus> activeStatuses() {
        return ACTIVE_STATUSES;
    }

    public boolean isActive() {
        return ACTIVE_STATUSES.contains(this);
    }

    public boolean isAssignable() {
        return isActive();
    }

    public boolean isTerminal() {
        return this == CLOSED;
    }

    public boolean canTransitionTo(TicketStatus target) {

        if (target == null || this == target) {
            return false;
        }

        return switch (this) {

            case OPEN ->
                target == IN_PROGRESS;

            case IN_PROGRESS ->
                target == PENDING
                        || target == RESOLVED;

            case PENDING ->
                target == IN_PROGRESS;

            case RESOLVED ->
                target == IN_PROGRESS
                        || target == CLOSED;

            case CLOSED ->
                false;
        };
    }
}
