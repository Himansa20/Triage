
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

public final class RoutingWorkerExecutionException
        extends RuntimeException {

    private final Worker worker;

    public RoutingWorkerExecutionException(
            Worker worker,
            Throwable cause) {

        super(
                "Routing worker failed: " + worker,
                cause);

        this.worker = worker;
    }

    public Worker getWorker() {

        return worker;
    }
}
