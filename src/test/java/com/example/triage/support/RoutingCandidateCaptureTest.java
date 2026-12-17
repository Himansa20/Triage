
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import com.example.triage.ticket.application.IntelligentRoutingService.RoutingCandidate;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RoutingCandidateCaptureTest {

    private static final long TIMEOUT_SECONDS = 5;

    private List<RoutingCandidate> createCandidates() {

        return List.of(
                new RoutingCandidate(101L, 0L, 1),
                new RoutingCandidate(102L, 0L, 2));
    }

    @Test
    void shouldCaptureRankingForFirstWorker()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        coordinator.captureRanking(
                                createCandidates());

                        return true;
                    });

            future.get(
                    TIMEOUT_SECONDS,
                    TimeUnit.SECONDS);

            assertThat(coordinator.hasCapturedRanking(
                    Worker.FIRST))
                    .isTrue();

            assertThat(coordinator.getCapturedCandidateIds(
                    Worker.FIRST))
                    .containsExactly(101L, 102L);

            assertThat(coordinator.getCapturedRankingCount())
                    .isEqualTo(1);

            assertThat(coordinator.getRemainingRankingCount())
                    .isEqualTo(1);
        }
    }

    @Test
    void shouldCaptureRankingsForBothWorkers()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        coordinator.captureRanking(
                                createCandidates());

                        return true;
                    });

            var second = coordinator.submit(
                    Worker.SECOND,
                    () -> {

                        coordinator.captureRanking(
                                createCandidates());

                        return true;
                    });

            first.get(
                    TIMEOUT_SECONDS,
                    TimeUnit.SECONDS);

            second.get(
                    TIMEOUT_SECONDS,
                    TimeUnit.SECONDS);

            assertThat(coordinator.getCapturedRankingCount())
                    .isEqualTo(2);

            assertThat(coordinator.isBothRanked())
                    .isTrue();

            assertThat(coordinator.getCapturedCandidateIds(
                    Worker.FIRST))
                    .containsExactly(101L, 102L);

            assertThat(coordinator.getCapturedCandidateIds(
                    Worker.SECOND))
                    .containsExactly(101L, 102L);
        }
    }

    @Test
    void shouldPreserveOriginalRankingSnapshot()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var candidates = new ArrayList<>(
                    createCandidates());

            var future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        coordinator.captureRanking(
                                candidates);

                        return true;
                    });

            future.get(
                    TIMEOUT_SECONDS,
                    TimeUnit.SECONDS);

            candidates.clear();

            assertThat(coordinator.getCapturedCandidateIds(
                    Worker.FIRST))
                    .containsExactly(101L, 102L);
        }
    }

    @Test
    void shouldReturnImmutableRanking()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        coordinator.captureRanking(
                                createCandidates());

                        return true;
                    });

            future.get(
                    TIMEOUT_SECONDS,
                    TimeUnit.SECONDS);

            assertThatThrownBy(() -> coordinator.getCapturedRanking(
                    Worker.FIRST).clear())
                    .isInstanceOf(
                            UnsupportedOperationException.class);
        }
    }

    @Test
    void shouldRejectDuplicateRankingCapture()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        coordinator.captureRanking(
                                createCandidates());

                        coordinator.captureRanking(
                                createCandidates());

                        return true;
                    });

            assertThatThrownBy(() -> future.get(
                    TIMEOUT_SECONDS,
                    TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(
                            IllegalStateException.class);

            assertThat(coordinator.getCapturedRankingCount())
                    .isEqualTo(1);

            assertThat(coordinator.getRemainingRankingCount())
                    .isEqualTo(1);
        }
    }

    @Test
    void shouldRejectMissingRanking() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            assertThat(coordinator.hasCapturedRanking(
                    Worker.SECOND))
                    .isFalse();

            assertThatThrownBy(() -> coordinator.getCapturedRanking(
                    Worker.SECOND))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(
                            "No candidate ranking captured");
        }
    }

    @Test
    void shouldRejectCaptureFromUnregisteredThread() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            assertThatThrownBy(() -> coordinator.captureRanking(
                    createCandidates()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(
                            "not a registered routing test worker");

            assertThat(coordinator.getCapturedRankingCount())
                    .isZero();
        }
    }
}
