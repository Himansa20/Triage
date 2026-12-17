
package com.example.triage.support;

import com.example.triage.support.CandidateAttemptTracker.CandidateAttemptObservation;
import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CandidateAttemptTrackerTest {

    private static final Long AGENT_A_ID = 101L;

    private static final Long AGENT_B_ID = 102L;

    private CandidateAttemptTracker tracker;

    @BeforeEach
    void setUp() {

        tracker = new CandidateAttemptTracker();
    }

    // CAT-01: INITIAL EMPTY STATE

    @Test
    void shouldInitializeEmptyTracker() {

        assertThat(tracker.getAttempts(Worker.FIRST))
                .isEmpty();

        assertThat(tracker.getAttempts(Worker.SECOND))
                .isEmpty();

        assertThat(tracker.getAttemptCount(Worker.FIRST))
                .isZero();

        assertThat(tracker.getAttemptCount(Worker.SECOND))
                .isZero();

        assertThat(tracker.getTotalAttemptCount())
                .isZero();

        assertThat(tracker.hasAttempts(Worker.FIRST))
                .isFalse();

        assertThat(tracker.hasAttempts(Worker.SECOND))
                .isFalse();
    }

    // CAT-02: RECORD FIRST OBSERVATION

    @Test
    void shouldRecordFirstObservation() {

        var observation = tracker.recordAttempt(
                Worker.FIRST,
                AGENT_A_ID,
                true);

        assertThat(observation)
                .isEqualTo(
                        new CandidateAttemptObservation(
                                Worker.FIRST,
                                1,
                                AGENT_A_ID,
                                true));

        assertThat(tracker.getAttempts(Worker.FIRST))
                .containsExactly(observation);

        assertThat(tracker.getAttemptCount(Worker.FIRST))
                .isEqualTo(1);

        assertThat(tracker.hasAttempts(Worker.FIRST))
                .isTrue();

        assertThat(tracker.getTotalAttemptCount())
                .isEqualTo(1);
    }

    // CAT-03: PRESERVE ATTEMPT ORDER

    @Test
    void shouldPreserveCandidateAttemptOrder() {

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_A_ID,
                false);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_B_ID,
                true);

        assertThat(tracker.getAttempts(Worker.SECOND))
                .containsExactly(
                        new CandidateAttemptObservation(
                                Worker.SECOND,
                                1,
                                AGENT_A_ID,
                                false),

                        new CandidateAttemptObservation(
                                Worker.SECOND,
                                2,
                                AGENT_B_ID,
                                true));
    }

    // CAT-04: INDEPENDENT WORKER SEQUENCES

    @Test
    void shouldMaintainIndependentWorkerSequences() {

        tracker.recordAttempt(
                Worker.FIRST,
                AGENT_A_ID,
                true);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_A_ID,
                false);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_B_ID,
                true);

        assertThat(tracker.getAttempts(Worker.FIRST))
                .extracting(
                        CandidateAttemptObservation::sequence)
                .containsExactly(1);

        assertThat(tracker.getAttempts(Worker.SECOND))
                .extracting(
                        CandidateAttemptObservation::sequence)
                .containsExactly(1, 2);

        assertThat(tracker.getAttemptCount(Worker.FIRST))
                .isEqualTo(1);

        assertThat(tracker.getAttemptCount(Worker.SECOND))
                .isEqualTo(2);

        assertThat(tracker.getTotalAttemptCount())
                .isEqualTo(3);
    }

    // CAT-05: EXTRACT CANDIDATE IDS

    @Test
    void shouldReturnAttemptedAgentIds() {

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_A_ID,
                false);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_B_ID,
                true);

        assertThat(
                tracker.getAttemptedAgentIds(Worker.SECOND))
                .containsExactly(
                        AGENT_A_ID,
                        AGENT_B_ID);

        assertThat(
                tracker.getAttemptedAgentIds(Worker.FIRST))
                .isEmpty();
    }

    // CAT-06: EXTRACT CAPACITY RESULTS

    @Test
    void shouldReturnCapacityResults() {

        tracker.recordAttempt(
                Worker.FIRST,
                AGENT_A_ID,
                true);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_A_ID,
                false);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_B_ID,
                true);

        assertThat(
                tracker.getCapacityResults(Worker.FIRST))
                .containsExactly(true);

        assertThat(
                tracker.getCapacityResults(Worker.SECOND))
                .containsExactly(false, true);
    }

    // CAT-07: IMMUTABLE OBSERVATION LIST

    @Test
    void shouldReturnImmutableObservations() {

        var observation = tracker.recordAttempt(
                Worker.FIRST,
                AGENT_A_ID,
                true);

        var snapshot = tracker.getAttempts(
                Worker.FIRST);

        assertThatThrownBy(
                () -> snapshot.add(observation))
                .isInstanceOf(
                        UnsupportedOperationException.class);

        assertThatThrownBy(snapshot::clear)
                .isInstanceOf(
                        UnsupportedOperationException.class);

        assertThat(tracker.getAttemptCount(Worker.FIRST))
                .isEqualTo(1);
    }

    // CAT-08: SNAPSHOT INDEPENDENCE

    @Test
    void shouldPreserveSnapshotIndependence() {

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_A_ID,
                false);

        var originalSnapshot = tracker.getAttempts(
                Worker.SECOND);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_B_ID,
                true);

        assertThat(originalSnapshot)
                .hasSize(1);

        assertThat(tracker.getAttempts(Worker.SECOND))
                .hasSize(2);

        assertThat(originalSnapshot.getFirst().agentId())
                .isEqualTo(AGENT_A_ID);
    }

    // CAT-09: INPUT VALIDATION

    @Test
    void shouldRejectInvalidInputs() {

        assertThatThrownBy(
                () -> tracker.recordAttempt(
                        null,
                        AGENT_A_ID,
                        true))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Worker must not be null");

        assertThatThrownBy(
                () -> tracker.recordAttempt(
                        Worker.FIRST,
                        null,
                        true))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(
                () -> tracker.recordAttempt(
                        Worker.FIRST,
                        0L,
                        true))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(
                () -> tracker.recordAttempt(
                        Worker.FIRST,
                        -1L,
                        true))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(
                () -> tracker.getAttempts(null))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(
                () -> tracker.getAttemptCount(null))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(
                () -> tracker.getAttemptedAgentIds(null))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(
                () -> tracker.getCapacityResults(null))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(
                () -> tracker.hasAttempts(null))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(
                () -> new CandidateAttemptObservation(
                        Worker.FIRST,
                        0,
                        AGENT_A_ID,
                        true))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(tracker.getTotalAttemptCount())
                .isZero();
    }

    // CAT-10: PRESERVE DUPLICATE OBSERVATIONS

    @Test
    void shouldPreserveDuplicateCandidateObservations() {

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_A_ID,
                false);

        tracker.recordAttempt(
                Worker.SECOND,
                AGENT_A_ID,
                false);

        assertThat(
                tracker.getAttemptedAgentIds(Worker.SECOND))
                .containsExactly(
                        AGENT_A_ID,
                        AGENT_A_ID);

        assertThat(tracker.getAttempts(Worker.SECOND))
                .extracting(
                        CandidateAttemptObservation::sequence)
                .containsExactly(1, 2);

        assertThat(tracker.getTotalAttemptCount())
                .isEqualTo(2);
    }

    // CAT-11: CONCURRENT INDEPENDENT WORKERS

    @Test
    void shouldRecordIndependentWorkersConcurrently()
            throws Exception {

        int attemptsPerWorker = 100;

        CountDownLatch ready = new CountDownLatch(2);

        CountDownLatch start = new CountDownLatch(1);

        try (var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofSeconds(10))) {

            try {

                var firstFuture = coordinator.submit(
                        Worker.FIRST,
                        () -> {

                            ready.countDown();

                            awaitStart(start);

                            for (int i = 0; i < attemptsPerWorker; i++) {

                                tracker.recordAttempt(
                                        Worker.FIRST,
                                        AGENT_A_ID,
                                        true);
                            }

                            return attemptsPerWorker;
                        });

                var secondFuture = coordinator.submit(
                        Worker.SECOND,
                        () -> {

                            ready.countDown();

                            awaitStart(start);

                            for (int i = 0; i < attemptsPerWorker; i++) {

                                tracker.recordAttempt(
                                        Worker.SECOND,
                                        AGENT_B_ID,
                                        false);
                            }

                            return attemptsPerWorker;
                        });

                assertThat(
                        ready.await(5, TimeUnit.SECONDS))
                        .isTrue();

                start.countDown();

                var results = coordinator.awaitResults(
                        firstFuture,
                        secondFuture);

                assertThat(results.first())
                        .isEqualTo(attemptsPerWorker);

                assertThat(results.second())
                        .isEqualTo(attemptsPerWorker);

                assertThat(
                        tracker.getAttemptCount(Worker.FIRST))
                        .isEqualTo(attemptsPerWorker);

                assertThat(
                        tracker.getAttemptCount(Worker.SECOND))
                        .isEqualTo(attemptsPerWorker);

                assertThat(tracker.getTotalAttemptCount())
                        .isEqualTo(attemptsPerWorker * 2);

                assertThat(tracker.getAttempts(Worker.FIRST))
                        .extracting(
                                CandidateAttemptObservation::sequence)
                        .containsExactlyElementsOf(
                                expectedSequences(
                                        attemptsPerWorker));

                assertThat(tracker.getAttempts(Worker.SECOND))
                        .extracting(
                                CandidateAttemptObservation::sequence)
                        .containsExactlyElementsOf(
                                expectedSequences(
                                        attemptsPerWorker));

                assertThat(
                        tracker.getAttemptedAgentIds(Worker.FIRST))
                        .containsOnly(AGENT_A_ID);

                assertThat(
                        tracker.getAttemptedAgentIds(Worker.SECOND))
                        .containsOnly(AGENT_B_ID);

                assertThat(
                        tracker.getCapacityResults(Worker.FIRST))
                        .containsOnly(true);

                assertThat(
                        tracker.getCapacityResults(Worker.SECOND))
                        .containsOnly(false);

            } finally {

                start.countDown();
            }
        }
    }

    // CAT-12: CONCURRENT SAME-WORKER RECORDING

    @Test
    void shouldMaintainSequenceDuringConcurrentRecording()
            throws Exception {

        int attemptsPerThread = 100;

        int totalAttempts = attemptsPerThread * 2;

        CountDownLatch ready = new CountDownLatch(2);

        CountDownLatch start = new CountDownLatch(1);

        try (var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofSeconds(10))) {

            try {

                var firstFuture = coordinator.submit(
                        Worker.FIRST,
                        () -> {

                            ready.countDown();

                            awaitStart(start);

                            for (int i = 0; i < attemptsPerThread; i++) {

                                tracker.recordAttempt(
                                        Worker.FIRST,
                                        AGENT_A_ID,
                                        true);
                            }

                            return attemptsPerThread;
                        });

                var secondFuture = coordinator.submit(
                        Worker.SECOND,
                        () -> {

                            ready.countDown();

                            awaitStart(start);

                            for (int i = 0; i < attemptsPerThread; i++) {

                                tracker.recordAttempt(
                                        Worker.FIRST,
                                        AGENT_B_ID,
                                        false);
                            }

                            return attemptsPerThread;
                        });

                assertThat(
                        ready.await(5, TimeUnit.SECONDS))
                        .isTrue();

                start.countDown();

                var results = coordinator.awaitResults(
                        firstFuture,
                        secondFuture);

                assertThat(results.first())
                        .isEqualTo(attemptsPerThread);

                assertThat(results.second())
                        .isEqualTo(attemptsPerThread);

                var observations = tracker.getAttempts(
                        Worker.FIRST);

                assertThat(observations)
                        .hasSize(totalAttempts);

                assertThat(observations)
                        .extracting(
                                CandidateAttemptObservation::sequence)
                        .containsExactlyElementsOf(
                                expectedSequences(totalAttempts));

                assertThat(observations)
                        .filteredOn(observation -> observation.agentId()
                                .equals(AGENT_A_ID))
                        .hasSize(attemptsPerThread)
                        .allMatch(
                                CandidateAttemptObservation::remainingCapacity);

                assertThat(observations)
                        .filteredOn(observation -> observation.agentId()
                                .equals(AGENT_B_ID))
                        .hasSize(attemptsPerThread)
                        .allMatch(observation -> !observation.remainingCapacity());

                assertThat(tracker.getAttempts(Worker.SECOND))
                        .isEmpty();

                assertThat(tracker.getTotalAttemptCount())
                        .isEqualTo(totalAttempts);

            } finally {

                start.countDown();
            }
        }
    }

    // TEST HELPERS

    private static void awaitStart(
            CountDownLatch start)
            throws InterruptedException {

        if (!start.await(5, TimeUnit.SECONDS)) {

            throw new IllegalStateException(
                    "Timed out waiting for recording start");
        }
    }

    private static java.util.List<Integer> expectedSequences(
            int count) {

        return IntStream.rangeClosed(1, count)
                .boxed()
                .toList();
    }
}
