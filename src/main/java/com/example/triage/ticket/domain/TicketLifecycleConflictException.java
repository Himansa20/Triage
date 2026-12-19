
package com.example.triage.ticket.domain;

public class TicketLifecycleConflictException
        extends RuntimeException {

    public TicketLifecycleConflictException(String message) {
        super(message);
    }
}
