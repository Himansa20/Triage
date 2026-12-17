
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class CandidateAttemptTracker {

    private final Map<Worker, List<CandidateAttemptObservation>> observations = new EnumMap<>(Worker.class);

    // INITIALIZE WORKER OBSERVATION STORAGE

    public CandidateAttemptTracker() {

        for (Worker worker : Worker.values()) {

            observations.put(
                    worker,
                    new ArrayList<>());
        }
    }

    // RECORD CANDIDATE CAPACITY OBSERVATION

    public synchronized CandidateAttemptObservation recordAttempt(
            Worker worker,
            Long agentId,
            boolean remainingCapacity) {

        Objects.requireNonNull(
                worker,
                "Worker must not be null");

        validateAgentId(agentId);

        List<CandidateAttemptObservation> workerObservations = observations.get(worker);

        int sequence = workerObservations.size() + 1;

        CandidateAttemptObservation observation = new CandidateAttemptObservation(
                worker,
                sequence,
                agentId,
                remainingCapacity);

        workerObservations.add(observation);

        return observation;
    }

    // GET IMMUTABLE WORKER OBSERVATIONS

    public synchronized List<CandidateAttemptObservation> getAttempts(
            Worker worker) {

        Objects.requireNonNull(
                worker,
                "Worker must not be null");

        return List.copyOf(
                observations.get(worker));
    }

    // GET WORKER CANDIDATE IDS

    public List<Long> getAttemptedAgentIds(
            Worker worker) {

        return getAttempts(worker)
                .stream()
                .map(CandidateAttemptObservation::agentId)
                .toList();
    }

    // GET WORKER CAPACITY CHECK RESULTS

    public List<Boolean> getCapacityResults(
            Worker worker) {

        return getAttempts(worker)
                .stream()
                .map(CandidateAttemptObservation::remainingCapacity)
                .toList();
    }

    // GET WORKER ATTEMPT COUNT

    public synchronized int getAttemptCount(
            Worker worker) {

        Objects.requireNonNull(
                worker,
                "Worker must not be null");

        return observations
                .get(worker)
                .size();
    }

    // GET TOTAL ATTEMPT COUNT

    public synchronized int getTotalAttemptCount() {

        return observations.values()
                .stream()
                .mapToInt(List::size)
                .sum();
    }

    // CHECK WHETHER WORKER HAS OBSERVATIONS

    public boolean hasAttempts(
            Worker worker) {

        return getAttemptCount(worker) > 0;
    }

    // VALIDATE AGENT ID

    private static void validateAgentId(
            Long agentId) {

        if (agentId == null || agentId <= 0) {

            throw new IllegalArgumentException(
                    "Agent ID must be greater than zero");
        }
    }

    // IMMUTABLE CANDIDATE ATTEMPT OBSERVATION

    public record CandidateAttemptObservation(
            Worker worker,
            int sequence,
            Long agentId,
            boolean remainingCapacity) {

        public CandidateAttemptObservation {

            Objects.requireNonNull(
                    worker,
                    "Worker must not be null");

            if (sequence <= 0) {

                throw new IllegalArgumentException(
                        "Sequence must be greater than zero");
            }

            validateAgentId(agentId);
        }
    }
}
