
package com.example.triage.support;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RoutingConcurrencyCoordinatorTest {

    @Test
    void shouldInitializeLatchesCorrectly() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            assertThat(coordinator.getRemainingRankingCount())
                    .isEqualTo(2);

            assertThat(coordinator.isBothRanked())
                    .isFalse();

            assertThat(coordinator.isFirstAssignmentCompleted())
                    .isFalse();

            assertThat(coordinator.getTimeout())
                    .isEqualTo(Duration.ofSeconds(30));
        }
    }

    @Test
    void shouldTrackBothRankingCompletions() {

        var coordinator = new RoutingConcurrencyCoordinator();

        coordinator.signalRankingCompleted();

        assertThat(coordinator.getRemainingRankingCount())
                .isEqualTo(1);

        assertThat(coordinator.isBothRanked())
                .isFalse();

        coordinator.signalRankingCompleted();

        assertThat(coordinator.getRemainingRankingCount())
                .isZero();

        assertThat(coordinator.isBothRanked())
                .isTrue();

        coordinator.awaitBothRanked();
    }

    @Test
    void shouldSignalFirstAssignmentCompletion() {

        var coordinator = new RoutingConcurrencyCoordinator();

        coordinator.signalFirstAssignmentCompleted();

        assertThat(coordinator.isFirstAssignmentCompleted())
                .isTrue();

        coordinator.awaitFirstAssignmentCompleted();
    }

    @Test
    void shouldTimeoutWhenRankingIsIncomplete() {

        var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofMillis(100));

        coordinator.signalRankingCompleted();

        assertThatThrownBy(
                coordinator::awaitBothRanked)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Timed out waiting for");
    }

    @Test
    void shouldTimeoutWhenFirstAssignmentIsIncomplete() {

        var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofMillis(100));

        assertThatThrownBy(
                coordinator::awaitFirstAssignmentCompleted)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Timed out waiting for");
    }

    @Test
    void shouldRejectInvalidTimeouts() {

        assertThatThrownBy(() -> new RoutingConcurrencyCoordinator(null))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(() -> new RoutingConcurrencyCoordinator(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> new RoutingConcurrencyCoordinator(
                Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldPreserveThreadInterruptStatus() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            Thread.currentThread().interrupt();

            try {

                assertThatThrownBy(
                        coordinator::awaitBothRanked)
                        .isInstanceOf(IllegalStateException.class)
                        .hasCauseInstanceOf(
                                InterruptedException.class);

                assertThat(Thread.currentThread().isInterrupted())
                        .isTrue();

            } finally {

                Thread.interrupted();
            }
        }
    }
}
