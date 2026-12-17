
package com.example.triage.support;

import java.time.Duration;
import java.util.Objects;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import com.example.triage.ticket.application.IntelligentRoutingService.RoutingCandidate;

import java.util.EnumMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.RejectedExecutionException;

import java.util.Set;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class RoutingConcurrencyCoordinator
        implements AutoCloseable {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private static final int WORKER_COUNT = 2;

    private static final String THREAD_NAME_PREFIX = "routing-test-worker-";

    private final Duration timeout;

    private final ExecutorService executorService;

    private final ThreadLocal<Worker> currentWorker = new ThreadLocal<>();
    private final Map<Worker, List<RoutingCandidate>> capturedRankings = new ConcurrentHashMap<>();
    private final CountDownLatch bothRanked = new CountDownLatch(2);

    private final CountDownLatch firstAssignmentDone = new CountDownLatch(1);
    private final BlockingQueue<Future<?>> completedTasks = new LinkedBlockingQueue<>();

    private final Set<Future<?>> submittedTasks = ConcurrentHashMap.newKeySet();

    private final Object lifecycleLock = new Object();

    private boolean closing;

    // ...........................................
    private void cancelAllUnfinishedTasks() {

        for (Future<?> task : submittedTasks) {

            if (!task.isDone()) {

                task.cancel(true);
            }
        }
    }

    private void cancelQueuedTasks(
            List<Runnable> queuedTasks) {

        for (Runnable task : queuedTasks) {

            if (task instanceof Future<?> future) {

                future.cancel(false);
            }
        }
    }

    private void awaitExecutorTermination() {

        long deadline = System.nanoTime() + timeout.toNanos();

        boolean interrupted = Thread.interrupted();

        try {

            while (!executorService.isTerminated()) {

                long remaining = deadline - System.nanoTime();

                if (remaining <= 0) {

                    throw new IllegalStateException(
                            "Routing test executor did not terminate. "
                                    + getSynchronizationState());
                }

                try {

                    boolean terminated = executorService.awaitTermination(
                            remaining,
                            TimeUnit.NANOSECONDS);

                    if (!terminated) {

                        throw new IllegalStateException(
                                "Routing test executor did not terminate. "
                                        + getSynchronizationState());
                    }

                } catch (InterruptedException exception) {

                    interrupted = true;

                    // Continue bounded cleanup.
                    // Restore interrupt status before returning.
                }
            }

        } finally {

            if (interrupted) {

                Thread.currentThread().interrupt();
            }
        }
    }

    // ...........................................................
    // CONSTRUCTORS
    public RoutingConcurrencyCoordinator() {

        this(DEFAULT_TIMEOUT);
    }

    public RoutingConcurrencyCoordinator(
            Duration timeout) {

        Objects.requireNonNull(
                timeout,
                "Timeout must not be null");

        if (timeout.isZero()
                || timeout.isNegative()) {

            throw new IllegalArgumentException(
                    "Timeout must be greater than zero");
        }

        this.timeout = timeout;

        this.executorService = Executors.newFixedThreadPool(
                WORKER_COUNT,
                createThreadFactory());
    }

    // THREAD FACTORY

    private ThreadFactory createThreadFactory() {

        AtomicInteger threadCounter = new AtomicInteger(0);

        return task -> {

            Thread thread = new Thread(
                    task,
                    THREAD_NAME_PREFIX
                            + threadCounter.incrementAndGet());

            thread.setDaemon(false);

            return thread;
        };
    }

    // WORKER TASK SUBMISSION

    public <T> Future<T> submit(
            Worker worker,
            Callable<T> task) {

        Objects.requireNonNull(
                worker,
                "Worker must not be null");

        Objects.requireNonNull(
                task,
                "Task must not be null");

        FutureTask<T> futureTask = new FutureTask<>(() -> {

            currentWorker.set(worker);

            try {

                return task.call();

            } finally {

                currentWorker.remove();
            }

        }) {

            @Override
            protected void done() {

                completedTasks.add(this);
            }
        };

        synchronized (lifecycleLock) {

            if (closing
                    || executorService.isShutdown()) {

                throw new RejectedExecutionException(
                        "Routing test coordinator is closing");
            }

            submittedTasks.add(futureTask);

            try {

                executorService.execute(futureTask);

            } catch (RuntimeException exception) {

                submittedTasks.remove(futureTask);

                futureTask.cancel(false);

                throw exception;
            }
        }

        return futureTask;
    }

    // task inspection methods
    public int getSubmittedTaskCount() {

        return submittedTasks.size();
    }

    public long getUnfinishedTaskCount() {

        return submittedTasks.stream()
                .filter(task -> !task.isDone())
                .count();
    }

    public long getCancelledTaskCount() {

        return submittedTasks.stream()
                .filter(Future::isCancelled)
                .count();
    }

    public boolean isClosing() {

        synchronized (lifecycleLock) {

            return closing;
        }
    }
    // CURRENT WORKER IDENTIFICATION

    public Worker getCurrentWorker() {

        Worker worker = currentWorker.get();

        if (worker == null) {

            throw new IllegalStateException(
                    "Current thread is not a registered "
                            + "routing test worker");
        }

        return worker;
    }

    // CANDIDATE RANKING CAPTURE

    public void captureRanking(
            List<RoutingCandidate> candidates) {

        Objects.requireNonNull(
                candidates,
                "Candidates must not be null");

        Worker worker = getCurrentWorker();

        List<RoutingCandidate> snapshot = List.copyOf(candidates);

        List<RoutingCandidate> previousRanking = capturedRankings.putIfAbsent(
                worker,
                snapshot);

        if (previousRanking != null) {

            throw new IllegalStateException(
                    "Candidate ranking already captured for: "
                            + worker);
        }

        signalRankingCompleted();
    }

    public List<RoutingCandidate> getCapturedRanking(
            Worker worker) {

        Objects.requireNonNull(
                worker,
                "Worker must not be null");

        List<RoutingCandidate> candidates = capturedRankings.get(worker);

        if (candidates == null) {

            throw new IllegalStateException(
                    "No candidate ranking captured for: "
                            + worker);
        }

        return candidates;
    }

    public List<Long> getCapturedCandidateIds(
            Worker worker) {

        return getCapturedRanking(worker)
                .stream()
                .map(RoutingCandidate::agentId)
                .toList();
    }

    public boolean hasCapturedRanking(
            Worker worker) {

        Objects.requireNonNull(
                worker,
                "Worker must not be null");

        return capturedRankings.containsKey(worker);
    }

    public int getCapturedRankingCount() {

        return capturedRankings.size();
    }

    // EXECUTOR STATE INSPECTION

    public int getWorkerCount() {

        return WORKER_COUNT;
    }

    public boolean isExecutorShutdown() {

        return executorService.isShutdown();
    }

    public boolean isExecutorTerminated() {

        return executorService.isTerminated();
    }

    // CANDIDATE RANKING SYNCHRONIZATION

    public void signalRankingCompleted() {

        bothRanked.countDown();
    }

    public void awaitBothRanked() {

        awaitLatch(
                bothRanked,
                "Both workers to complete candidate ranking");
    }

    // FIRST ASSIGNMENT SYNCHRONIZATION

    public void signalFirstAssignmentCompleted() {

        firstAssignmentDone.countDown();
    }

    public void awaitFirstAssignmentCompleted() {

        awaitLatch(
                firstAssignmentDone,
                "First worker to complete assignment");
    }

    // LATCH STATE INSPECTION

    public long getRemainingRankingCount() {

        return bothRanked.getCount();
    }

    public boolean isBothRanked() {

        return bothRanked.getCount() == 0;
    }

    public boolean isFirstAssignmentCompleted() {

        return firstAssignmentDone.getCount() == 0;
    }

    // COMMON TIMEOUT AND INTERRUPTION HANDLING

    private void awaitLatch(
            CountDownLatch latch,
            String operation) {

        try {

            boolean completed = latch.await(
                    timeout.toNanos(),
                    TimeUnit.NANOSECONDS);

            if (!completed) {

                throw new IllegalStateException(
                        "Timed out waiting for: "
                                + operation);
            }

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Interrupted while waiting for: "
                            + operation,
                    exception);
        }
    }

    public Duration getTimeout() {

        return timeout;
    }

    // EXECUTOR RESOURCE CLEANUP

    @Override
    public void close() {

        if (currentWorker.get() != null) {

            throw new IllegalStateException(
                    "Coordinator cannot be closed "
                            + "from its own worker thread");
        }

        List<Runnable> queuedTasks;

        synchronized (lifecycleLock) {

            closing = true;

            // Cancel futures before interrupting running tasks.
            // Queued tasks are cancelled first.

            for (Future<?> task : submittedTasks) {

                if (!task.isDone()) {

                    task.cancel(false);
                }
            }

            queuedTasks = executorService.shutdownNow();
        }

        cancelQueuedTasks(queuedTasks);

        awaitExecutorTermination();
    }

    public String getSynchronizationState() {

        return "remainingRankingCount="
                + getRemainingRankingCount()

                + ", capturedRankingCount="
                + getCapturedRankingCount()

                + ", firstAssignmentCompleted="
                + isFirstAssignmentCompleted()

                + ", submittedTaskCount="
                + getSubmittedTaskCount()

                + ", unfinishedTaskCount="
                + getUnfinishedTaskCount()

                + ", cancelledTaskCount="
                + getCancelledTaskCount()

                + ", closing="
                + isClosing()

                + ", executorShutdown="
                + isExecutorShutdown()

                + ", executorTerminated="
                + isExecutorTerminated();
    }

    private void cancelUnfinished(
            Future<?> firstFuture,
            Future<?> secondFuture) {

        if (!firstFuture.isDone()) {

            firstFuture.cancel(true);
        }

        if (!secondFuture.isDone()) {

            secondFuture.cancel(true);
        }
    }

    public <T> WorkerResults<T> awaitResults(
            Future<T> firstFuture,
            Future<T> secondFuture)
            throws TimeoutException {

        Objects.requireNonNull(
                firstFuture,
                "First future must not be null");

        Objects.requireNonNull(
                secondFuture,
                "Second future must not be null");

        if (firstFuture == secondFuture) {

            throw new IllegalArgumentException(
                    "Worker futures must be different");
        }

        long deadline = System.nanoTime() + timeout.toNanos();

        Map<Worker, T> results = new EnumMap<>(Worker.class);

        try {

            while (results.size() < WORKER_COUNT) {

                long remaining = deadline - System.nanoTime();

                if (remaining <= 0) {

                    throw new TimeoutException(
                            "Routing worker deadline exceeded. "
                                    + getSynchronizationState());
                }

                Future<?> completedFuture = completedTasks.poll(
                        remaining,
                        TimeUnit.NANOSECONDS);

                if (completedFuture == null) {

                    throw new TimeoutException(
                            "Timed out waiting for routing workers. "
                                    + getSynchronizationState());
                }

                Worker worker;

                Future<T> typedFuture;

                if (completedFuture == firstFuture) {

                    worker = Worker.FIRST;
                    typedFuture = firstFuture;

                } else if (completedFuture == secondFuture) {

                    worker = Worker.SECOND;
                    typedFuture = secondFuture;

                } else {

                    // Ignore unrelated completed tasks.

                    continue;
                }

                try {

                    T result = typedFuture.get();

                    results.put(worker, result);

                } catch (ExecutionException exception) {

                    throw new RoutingWorkerExecutionException(
                            worker,
                            exception.getCause());

                } catch (CancellationException exception) {

                    throw new RoutingWorkerExecutionException(
                            worker,
                            exception);
                }
            }

            return new WorkerResults<>(
                    results.get(Worker.FIRST),
                    results.get(Worker.SECOND));

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Interrupted while waiting for routing workers. "
                            + getSynchronizationState(),
                    exception);

        } finally {

            cancelUnfinished(
                    firstFuture,
                    secondFuture);
        }
    }

    public record WorkerResults<T>(
            T first,
            T second) {
    }
    // WORKER IDENTIFIERS

    public enum Worker {

        FIRST,

        SECOND
    }

}
