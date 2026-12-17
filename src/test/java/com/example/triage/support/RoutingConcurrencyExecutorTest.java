
package com.example.triage.support;

import com.example.triage.support.RoutingConcurrencyCoordinator.Worker;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RoutingConcurrencyExecutorTest {

    private static final long TEST_TIMEOUT_SECONDS = 5;

    @Test
    void shouldConfigureTwoWorkers() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            assertThat(coordinator.getWorkerCount())
                    .isEqualTo(2);

            assertThat(coordinator.isExecutorShutdown())
                    .isFalse();

            assertThat(coordinator.isExecutorTerminated())
                    .isFalse();
        }
    }

    @Test
    void shouldExecuteTasksAndReturnResults()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            Future<String> firstFuture = coordinator.submit(
                    Worker.FIRST,
                    () -> "FIRST_RESULT");

            Future<String> secondFuture = coordinator.submit(
                    Worker.SECOND,
                    () -> "SECOND_RESULT");

            assertThat(firstFuture.get(
                    TEST_TIMEOUT_SECONDS,
                    TimeUnit.SECONDS))
                    .isEqualTo("FIRST_RESULT");

            assertThat(secondFuture.get(
                    TEST_TIMEOUT_SECONDS,
                    TimeUnit.SECONDS))
                    .isEqualTo("SECOND_RESULT");
        }
    }

    @Test
    void shouldIdentifyLogicalWorkers()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            Future<Worker> firstFuture = coordinator.submit(
                    Worker.FIRST,
                    coordinator::getCurrentWorker);

            Future<Worker> secondFuture = coordinator.submit(
                    Worker.SECOND,
                    coordinator::getCurrentWorker);

            assertThat(firstFuture.get(
                    TEST_TIMEOUT_SECONDS,
                    TimeUnit.SECONDS))
                    .isEqualTo(Worker.FIRST);

            assertThat(secondFuture.get(
                    TEST_TIMEOUT_SECONDS,
                    TimeUnit.SECONDS))
                    .isEqualTo(Worker.SECOND);
        }
    }

    @Test
    void shouldExecuteTwoTasksConcurrently()
            throws Exception {

        try (var coordinator = new RoutingConcurrencyCoordinator(
                Duration.ofSeconds(10))) {

            CountDownLatch bothStarted = new CountDownLatch(2);

            CountDownLatch releaseWorkers = new CountDownLatch(1);

            try {

                Future<String> firstFuture = coordinator.submit(
                        Worker.FIRST,
                        () -> {

                            bothStarted.countDown();

                            if (!releaseWorkers.await(
                                    TEST_TIMEOUT_SECONDS,
                                    TimeUnit.SECONDS)) {

                                throw new IllegalStateException(
                                        "First worker timed out");
                            }

                            return Thread.currentThread()
                                    .getName();
                        });

                Future<String> secondFuture = coordinator.submit(
                        Worker.SECOND,
                        () -> {

                            bothStarted.countDown();

                            if (!releaseWorkers.await(
                                    TEST_TIMEOUT_SECONDS,
                                    TimeUnit.SECONDS)) {

                                throw new IllegalStateException(
                                        "Second worker timed out");
                            }

                            return Thread.currentThread()
                                    .getName();
                        });

                assertThat(bothStarted.await(
                        TEST_TIMEOUT_SECONDS,
                        TimeUnit.SECONDS))
                        .isTrue();

                releaseWorkers.countDown();

                String firstThreadName = firstFuture.get(
                        TEST_TIMEOUT_SECONDS,
                        TimeUnit.SECONDS);

                String secondThreadName = secondFuture.get(
                        TEST_TIMEOUT_SECONDS,
                        TimeUnit.SECONDS);

                assertThat(firstThreadName)
                        .startsWith("routing-test-worker-");

                assertThat(secondThreadName)
                        .startsWith("routing-test-worker-");

                assertThat(firstThreadName)
                        .isNotEqualTo(secondThreadName);

            } finally {

                releaseWorkers.countDown();
            }
        }
    }

    @Test
    void shouldRejectUnregisteredThread() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            assertThatThrownBy(
                    coordinator::getCurrentWorker)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(
                            "not a registered routing test worker");
        }
    }

    @Test
    void shouldPropagateWorkerException() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            Future<String> future = coordinator.submit(
                    Worker.FIRST,
                    () -> {

                        throw new IllegalArgumentException(
                                "Test worker failure");
                    });

            assertThatThrownBy(() -> future.get(
                    TEST_TIMEOUT_SECONDS,
                    TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(
                            IllegalArgumentException.class);
        }
    }

    @Test
    void shouldRejectNullWorkerAndTask() {

        try (var coordinator = new RoutingConcurrencyCoordinator()) {

            assertThatThrownBy(() -> coordinator.submit(
                    null,
                    () -> "RESULT"))
                    .isInstanceOf(NullPointerException.class);

            assertThatThrownBy(() -> coordinator.submit(
                    Worker.FIRST,
                    null))
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @Test
    void shouldShutdownExecutorOnClose()
            throws Exception {

        var coordinator = new RoutingConcurrencyCoordinator();

        try (coordinator) {

            Future<String> future = coordinator.submit(
                    Worker.FIRST,
                    () -> "COMPLETED");

            assertThat(future.get(
                    TEST_TIMEOUT_SECONDS,
                    TimeUnit.SECONDS))
                    .isEqualTo("COMPLETED");
        }

        assertThat(coordinator.isExecutorShutdown())
                .isTrue();

        assertThat(coordinator.isExecutorTerminated())
                .isTrue();
    }

    @Test
    void shouldRejectTasksAfterExecutorShutdown() {

        var coordinator = new RoutingConcurrencyCoordinator();

        coordinator.close();

        assertThatThrownBy(() -> coordinator.submit(
                Worker.FIRST,
                () -> "RESULT"))
                .isInstanceOf(
                        RejectedExecutionException.class);
    }
}
