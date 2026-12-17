
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.CancellationException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

class RoutingWorkerFailureHandlingTest {

    private static final long WAIT_SECONDS = 5;

    @Test
    void shouldReturnBothSuccessfulResults()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> "FIRST_RESULT");

            var second = coordinator.submit(
                    Worker.SECOND,
                    () -> "SECOND_RESULT");

            var results = coordinator.awaitResults(
                    first,
                    second);

            assertThat(results.first())
                    .isEqualTo("FIRST_RESULT");

            assertThat(results.second())
                    .isEqualTo("SECOND_RESULT");
        }
    }

    @Test
    void shouldPreserveLogicalWorkerResultOrder()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            CountDownLatch releaseFirst = new CountDownLatch(1);

            try {

                var first = coordinator.submit(
                        Worker.FIRST,
                        () -> {

                            releaseFirst.await();

                            return "FIRST_RESULT";
                        });

                var second = coordinator.submit(
                        Worker.SECOND,
                        () -> "SECOND_RESULT");

                assertThat(second.get(
                        WAIT_SECONDS,
                        TimeUnit.SECONDS))
                        .isEqualTo("SECOND_RESULT");

                releaseFirst.countDown();

                var results = coordinator.awaitResults(
                        first,
                        second);

                assertThat(results.first())
                        .isEqualTo("FIRST_RESULT");

                assertThat(results.second())
                        .isEqualTo("SECOND_RESULT");

            } finally {

                releaseFirst.countDown();
            }
        }
    }

    @Test
    void shouldPropagateFirstWorkerFailure() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            CountDownLatch blocker = new CountDownLatch(1);

            try {

                var first = coordinator.<String>submit(
                        Worker.FIRST,
                        () -> {

                            throw new IllegalArgumentException(
                                    "FIRST_FAILURE");
                        });

                var second = coordinator.submit(
                        Worker.SECOND,
                        () -> {

                            blocker.await();

                            return "SECOND_RESULT";
                        });

                Throwable failure = catchThrowable(
                        () -> coordinator.awaitResults(
                                first,
                                second));

                assertThat(failure)
                        .isInstanceOf(
                                RoutingWorkerExecutionException.class)
                        .hasCauseInstanceOf(
                                IllegalArgumentException.class);

                var workerFailure = (RoutingWorkerExecutionException) failure;

                assertThat(workerFailure.getWorker())
                        .isEqualTo(Worker.FIRST);

                assertThat(workerFailure.getCause())
                        .hasMessage("FIRST_FAILURE");

                assertThat(second.isCancelled())
                        .isTrue();

            } finally {

                blocker.countDown();
            }
        }
    }

    @Test
    void shouldDetectSecondWorkerFailureWithoutWaitingForFirst() {

        try (var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofSeconds(5))) {

            CountDownLatch blocker = new CountDownLatch(1);

            try {

                var first = coordinator.submit(
                        Worker.FIRST,
                        () -> {

                            blocker.await();

                            return "FIRST_RESULT";
                        });

                var second = coordinator.<String>submit(
                        Worker.SECOND,
                        () -> {

                            throw new IllegalStateException(
                                    "SECOND_FAILURE");
                        });

                Throwable failure = catchThrowable(
                        () -> coordinator.awaitResults(
                                first,
                                second));

                assertThat(failure)
                        .isInstanceOf(
                                RoutingWorkerExecutionException.class)
                        .hasCauseInstanceOf(
                                IllegalStateException.class);

                var workerFailure = (RoutingWorkerExecutionException) failure;

                assertThat(workerFailure.getWorker())
                        .isEqualTo(Worker.SECOND);

                assertThat(workerFailure.getCause())
                        .hasMessage("SECOND_FAILURE");

                assertThat(first.isCancelled())
                        .isTrue();

            } finally {

                blocker.countDown();
            }
        }
    }

    @Test
    void shouldCancelBothWorkersOnTimeout() {

        try (var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofMillis(500))) {

            CountDownLatch blocker = new CountDownLatch(1);

            try {

                var first = coordinator.submit(
                        Worker.FIRST,
                        () -> {

                            blocker.await();

                            return "FIRST_RESULT";
                        });

                var second = coordinator.submit(
                        Worker.SECOND,
                        () -> {

                            blocker.await();

                            return "SECOND_RESULT";
                        });

                assertThatThrownBy(
                        () -> coordinator.awaitResults(
                                first,
                                second))
                        .isInstanceOf(TimeoutException.class)
                        .hasMessageContaining(
                                "remainingRankingCount=");

                assertThat(first.isCancelled())
                        .isTrue();

                assertThat(second.isCancelled())
                        .isTrue();

            } finally {

                blocker.countDown();
            }
        }
    }

    @Test
    void shouldPreserveSuccessfulWorkerWhenOtherTimesOut()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofMillis(500))) {

            CountDownLatch blocker = new CountDownLatch(1);

            try {

                var first = coordinator.submit(
                        Worker.FIRST,
                        () -> "FIRST_RESULT");

                var second = coordinator.submit(
                        Worker.SECOND,
                        () -> {

                            blocker.await();

                            return "SECOND_RESULT";
                        });

                assertThat(first.get(
                        WAIT_SECONDS,
                        TimeUnit.SECONDS))
                        .isEqualTo("FIRST_RESULT");

                assertThatThrownBy(
                        () -> coordinator.awaitResults(
                                first,
                                second))
                        .isInstanceOf(TimeoutException.class);

                assertThat(first.isCancelled())
                        .isFalse();

                assertThat(second.isCancelled())
                        .isTrue();

            } finally {

                blocker.countDown();
            }
        }
    }

    @Test
    void shouldPropagateWorkerCancellation() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            CountDownLatch blocker = new CountDownLatch(1);

            try {

                var first = coordinator.submit(
                        Worker.FIRST,
                        () -> {

                            blocker.await();

                            return "FIRST_RESULT";
                        });

                var second = coordinator.submit(
                        Worker.SECOND,
                        () -> {

                            blocker.await();

                            return "SECOND_RESULT";
                        });

                first.cancel(true);

                Throwable failure = catchThrowable(
                        () -> coordinator.awaitResults(
                                first,
                                second));

                assertThat(failure)
                        .isInstanceOf(
                                RoutingWorkerExecutionException.class)
                        .hasCauseInstanceOf(
                                CancellationException.class);

                assertThat(
                        ((RoutingWorkerExecutionException) failure).getWorker())
                        .isEqualTo(Worker.FIRST);

                assertThat(second.isCancelled())
                        .isTrue();

            } finally {

                blocker.countDown();
            }
        }
    }

    @Test
    void shouldPreserveInterruptStatusAndCancelWorkers() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            CountDownLatch blocker = new CountDownLatch(1);

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        blocker.await();

                        return "FIRST_RESULT";
                    });

            var second = coordinator.submit(
                    Worker.SECOND,
                    () -> {

                        blocker.await();

                        return "SECOND_RESULT";
                    });

            Thread.currentThread().interrupt();

            try {

                assertThatThrownBy(
                        () -> coordinator.awaitResults(
                                first,
                                second))
                        .isInstanceOf(
                                IllegalStateException.class)
                        .hasCauseInstanceOf(
                                InterruptedException.class);

                assertThat(Thread.currentThread()
                        .isInterrupted())
                        .isTrue();

                assertThat(first.isCancelled())
                        .isTrue();

                assertThat(second.isCancelled())
                        .isTrue();

            } finally {

                Thread.interrupted();

                blocker.countDown();
            }
        }
    }

    @Test
    void shouldRejectInvalidFutureArguments() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> "FIRST_RESULT");

            assertThatThrownBy(
                    () -> coordinator.awaitResults(
                            first,
                            null))
                    .isInstanceOf(
                            NullPointerException.class);

            assertThatThrownBy(
                    () -> coordinator.awaitResults(
                            first,
                            first))
                    .isInstanceOf(
                            IllegalArgumentException.class);
        }
    }

    @Test
    void shouldExposeSynchronizationDiagnostics() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            assertThat(coordinator
                    .getSynchronizationState())
                    .contains(
                            "remainingRankingCount=2",
                            "capturedRankingCount=0",
                            "firstAssignmentCompleted=false",
                            "executorShutdown=false",
                            "executorTerminated=false");
        }
    }
}
