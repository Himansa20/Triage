
package com.example.triage.shared.messaging.publisher;

public class EventPublishingException extends RuntimeException {

    public EventPublishingException(String message) {
        super(message);
    }

    public EventPublishingException(
            String message,
            Throwable cause) {

        super(message, cause);
    }
}
