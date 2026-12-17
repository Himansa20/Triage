
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RoutingExecutorResourceCleanupTest {

    private static final long WAIT_SECONDS = 5;

    @Test
    void shouldTrackSubmittedTasks()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> "FIRST");

            var second = coordinator.submit(
                    Worker.SECOND,
                    () -> "SECOND");

            coordinator.awaitResults(first, second);

            assertThat(coordinator.getSubmittedTaskCount())
                    .isEqualTo(2);

            assertThat(coordinator.getUnfinishedTaskCount())
                    .isZero();

            assertThat(coordinator.getCancelledTaskCount())
                    .isZero();
        }
    }

    @Test
    void shouldCloseExecutorWithoutSubmittedTasks() {

        var coordinator = new RoutingConcurrencyCoordinator();

        coordinator.close();

        assertThat(coordinator.isClosing())
                .isTrue();

        assertThat(coordinator.isExecutorShutdown())
                .isTrue();

        assertThat(coordinator.isExecutorTerminated())
                .isTrue();

        assertThat(coordinator.getSubmittedTaskCount())
                .isZero();
    }

    @Test
    void shouldPreserveCompletedTasksAfterClose()
            throws Exception {

        var coordinator = new RoutingConcurrencyCoordinator();

        try (coordinator) {

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> "FIRST");

            var second = coordinator.submit(
                    Worker.SECOND,
                    () -> "SECOND");

            coordinator.awaitResults(first, second);
        }

        assertThat(coordinator.getSubmittedTaskCount())
                .isEqualTo(2);

        assertThat(coordinator.getCancelledTaskCount())
                .isZero();

        assertThat(coordinator.getUnfinishedTaskCount())
                .isZero();

        assertThat(coordinator.isExecutorTerminated())
                .isTrue();
    }

    @Test
    void shouldCancelRunningWorkersOnClose()
            throws Exception {

        var coordinator = new RoutingConcurrencyCoordinator();

        CountDownLatch bothStarted = new CountDownLatch(2);

        CountDownLatch blocker = new CountDownLatch(1);

        CountDownLatch bothExited = new CountDownLatch(2);

        try (coordinator) {

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        bothStarted.countDown();

                        try {

                            blocker.await();

                            return "FIRST";

                        } finally {

                            bothExited.countDown();
                        }
                    });

            var second = coordinator.submit(
                    Worker.SECOND,
                    () -> {

                        bothStarted.countDown();

                        try {

                            blocker.await();

                            return "SECOND";

                        } finally {

                            bothExited.countDown();
                        }
                    });

            assertThat(bothStarted.await(
                    WAIT_SECONDS,
                    TimeUnit.SECONDS))
                    .isTrue();

            coordinator.close();

            assertThat(first.isCancelled())
                    .isTrue();

            assertThat(second.isCancelled())
                    .isTrue();

            assertThat(bothExited.getCount())
                    .isZero();

            assertThat(coordinator.isExecutorTerminated())
                    .isTrue();

            assertThat(coordinator.getCancelledTaskCount())
                    .isEqualTo(2);

        } finally {

            blocker.countDown();
        }
    }

    @Test
    void shouldCancelQueuedTaskWithoutExecutingIt()
            throws Exception {

        var coordinator = new RoutingConcurrencyCoordinator();

        CountDownLatch bothStarted = new CountDownLatch(2);

        CountDownLatch blocker = new CountDownLatch(1);

        AtomicBoolean queuedTaskExecuted = new AtomicBoolean(false);

        try (coordinator) {

            var first = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        bothStarted.countDown();

                        blocker.await();

                        return "FIRST";
                    });

            var second = coordinator.submit(
                    Worker.SECOND,
                    () -> {

                        bothStarted.countDown();

                        blocker.await();

                        return "SECOND";
                    });

            assertThat(bothStarted.await(
                    WAIT_SECONDS,
                    TimeUnit.SECONDS))
                    .isTrue();

            var queued = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        queuedTaskExecuted.set(true);

                        return "QUEUED";
                    });

            assertThat(coordinator.getSubmittedTaskCount())
                    .isEqualTo(3);

            assertThat(queued.isDone())
                    .isFalse();

            coordinator.close();

            assertThat(first.isCancelled())
                    .isTrue();

            assertThat(second.isCancelled())
                    .isTrue();

            assertThat(queued.isCancelled())
                    .isTrue();

            assertThat(coordinator.getUnfinishedTaskCount())
                    .isZero();

            assertThat(coordinator.isExecutorTerminated())
                    .isTrue();

            // Whether a queued task starts during shutdown
            // depends on the cancellation race.
            // Its final Future must be terminal.

            assertThat(queued.isDone())
                    .isTrue();

        } finally {

            blocker.countDown();
        }
    }

    @Test
    void shouldAllowRepeatedCloseCalls() {

        var coordinator = new RoutingConcurrencyCoordinator();

        coordinator.close();

        coordinator.close();

        assertThat(coordinator.isExecutorTerminated())
                .isTrue();

        assertThat(coordinator.isClosing())
                .isTrue();
    }

    @Test
    void shouldRejectSubmissionAfterClose() {

        var coordinator = new RoutingConcurrencyCoordinator();

        coordinator.close();

        assertThatThrownBy(() -> coordinator.submit(
                Worker.FIRST,
                () -> "REJECTED"))
                .isInstanceOf(
                        RejectedExecutionException.class);

        assertThat(coordinator.getSubmittedTaskCount())
                .isZero();
    }

    @Test
    void shouldPreserveInterruptStatusDuringClose()
            throws Exception {

        var coordinator = new RoutingConcurrencyCoordinator();

        CountDownLatch started = new CountDownLatch(1);

        CountDownLatch blocker = new CountDownLatch(1);

        try (coordinator) {

            var future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        started.countDown();

                        blocker.await();

                        return "FIRST";
                    });

            assertThat(started.await(
                    WAIT_SECONDS,
                    TimeUnit.SECONDS))
                    .isTrue();

            Thread.currentThread().interrupt();

            try {

                coordinator.close();

                assertThat(Thread.currentThread()
                        .isInterrupted())
                        .isTrue();

                assertThat(future.isCancelled())
                        .isTrue();

                assertThat(coordinator
                        .isExecutorTerminated())
                        .isTrue();

            } finally {

                Thread.interrupted();
            }

        } finally {

            blocker.countDown();
        }
    }

    @Test
    void shouldRejectCloseFromOwnWorkerThread() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            var future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        coordinator.close();

                        return "UNEXPECTED";
                    });

            assertThatThrownBy(() -> future.get(
                    WAIT_SECONDS,
                    TimeUnit.SECONDS))
                    .isInstanceOf(
                            ExecutionException.class)
                    .hasCauseInstanceOf(
                            IllegalStateException.class);

            assertThat(coordinator.isClosing())
                    .isFalse();
        }
    }

    @Test
    void shouldReportTerminationTimeoutForBlockedWorker()
            throws Exception {

        var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofMillis(500));

        CountDownLatch started = new CountDownLatch(1);

        CountDownLatch releaseWorker = new CountDownLatch(1);

        CountDownLatch exited = new CountDownLatch(1);

        try {

            var future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        started.countDown();

                        try {

                            boolean released = false;

                            while (!released) {

                                try {

                                    releaseWorker.await();

                                    released = true;

                                } catch (InterruptedException ignored) {

                                    // Simulate a temporarily
                                    // non-cooperative worker.
                                }
                            }

                            return "FIRST";

                        } finally {

                            exited.countDown();
                        }
                    });

            assertThat(started.await(
                    WAIT_SECONDS,
                    TimeUnit.SECONDS))
                    .isTrue();

            assertThatThrownBy(coordinator::close)
                    .isInstanceOf(
                            IllegalStateException.class)
                    .hasMessageContaining(
                            "executor did not terminate");

            assertThat(future.isCancelled())
                    .isTrue();

            assertThat(coordinator.isExecutorShutdown())
                    .isTrue();

            assertThat(coordinator.isExecutorTerminated())
                    .isFalse();

        } finally {

            releaseWorker.countDown();

            try {

                assertThat(exited.await(
                        WAIT_SECONDS,
                        TimeUnit.SECONDS))
                        .isTrue();

            } finally {

                coordinator.close();
            }
        }

        assertThat(coordinator.isExecutorTerminated())
                .isTrue();
    }
}
