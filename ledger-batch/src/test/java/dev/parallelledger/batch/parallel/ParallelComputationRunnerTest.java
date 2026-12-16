package dev.parallelledger.batch.parallel;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.parallelledger.api.ComputationResult;
import dev.parallelledger.api.LoadMode;
import dev.parallelledger.api.RunScope;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The runner with fake computations: no Spark, no database, a few milliseconds per test.
 * Latches make every step explicit, so the tests never depend on sleep() or on luck.
 */
@Timeout(value = 20, unit = TimeUnit.SECONDS)   // a broken runner fails the test instead of hanging the build
class ParallelComputationRunnerTest {

    private static final long GB = 1024L * 1024 * 1024;
    private static final RunScope SCOPE = new RunScope(LoadMode.FULL, null, null);

    private final RunTracker tracker = new RunTracker();

    private static ParallelComputationRunner runner(int maxConcurrent, boolean forceSerial) {
        return new ParallelComputationRunner(
                new ExecutionPolicy(new OrchestrationProperties(maxConcurrent, 2048, forceSerial), 8 * GB));
    }

    @Test
    void startsTheFirstThreeOfThePlanAndTheFourthOnlyWhenASlotIsFree() throws Exception {
        FakeComputation light1 = FakeComputation.blocking("light-1", 1, tracker);
        FakeComputation medium = FakeComputation.blocking("medium", 2, tracker);
        FakeComputation light2 = FakeComputation.blocking("light-2", 1, tracker);
        FakeComputation heavy = FakeComputation.blocking("heavy", 3, tracker);
        // Plan order: heavy, medium, light-1, light-2.

        // runAll() blocks until everything is done, so it runs in another thread while the test drives it.
        CompletableFuture<List<ComputationResult>> run = CompletableFuture.supplyAsync(
                () -> runner(3, false).runAll(List.of(light1, medium, light2, heavy), SCOPE, result -> { }));

        heavy.started.await();
        medium.started.await();
        light1.started.await();
        // Which three run is guaranteed; the order in which they reach run() can differ by microseconds.
        assertThat(tracker.started).containsExactlyInAnyOrder("heavy", "medium", "light-1");
        // The fourth must wait: give it a fair chance to start by mistake.
        assertThat(light2.started.await(200, TimeUnit.MILLISECONDS)).isFalse();

        medium.release.countDown();     // one slot becomes free...
        light2.started.await();         // ...and the next computation of the plan starts

        heavy.release.countDown();
        light1.release.countDown();
        light2.release.countDown();
        assertThat(run.get(10, TimeUnit.SECONDS)).hasSize(4);
        assertThat(tracker.maxRunning()).isLessThanOrEqualTo(3);
    }

    @Test
    void firstFailureCancelsTheRunningOnesAndNeverStartsThePendingOnes() {
        FakeComputation slow = FakeComputation.blocking("slow", 3, tracker);
        // Fails only once "slow" is running, so there is something to cancel.
        FakeComputation failing = FakeComputation.failing("failing", 2, tracker, slow.started);
        FakeComputation pending = FakeComputation.quick("pending", 1, tracker);
        // Limit 2: slow and failing run, pending waits for a slot.

        assertThatThrownBy(() -> runner(2, false).runAll(List.of(slow, failing, pending), SCOPE, result -> { }))
                .isInstanceOf(ComputationFailedException.class)
                .hasMessageContaining("failing");

        // runAll() returned only after every thread ended (try-with-resources close), so these are final values.
        assertThat(slow.cancelled).as("Spark jobs of 'slow' cancelled").isTrue();
        assertThat(slow.interrupted).as("thread of 'slow' interrupted").isTrue();
        assertThat(pending.started.getCount()).as("'pending' never started").isEqualTo(1);
        assertThat(tracker.started).containsExactlyInAnyOrder("slow", "failing");
    }

    @Test
    void serialPlanRunsOneAtATimeLightestFirst() {
        FakeComputation heavy = FakeComputation.quick("heavy", 3, tracker);
        FakeComputation medium = FakeComputation.quick("medium", 2, tracker);
        FakeComputation light = FakeComputation.quick("light", 1, tracker);

        List<ComputationResult> results = runner(3, true).runAll(List.of(heavy, medium, light), SCOPE, result -> { });

        assertThat(tracker.started).containsExactly("light", "medium", "heavy");
        assertThat(tracker.maxRunning()).isEqualTo(1);
        assertThat(results).extracting(ComputationResult::name).containsExactly("light", "medium", "heavy");
    }

    // Guards the runner's thread confinement. If the callback ran in the virtual threads instead,
    // two computations finishing at the same moment would call add() on the same ArrayList.
    // ArrayList is not thread-safe: add() reads the size, writes the slot, then increments the size,
    // so two threads can write the same slot and one result is lost. That happens only now and then,
    // under load, so checking the results is not enough: this test checks which thread runs the callback.
    @Test
    void resultsAreHandedOverInTheCallerThread() {
        Thread caller = Thread.currentThread();
        // A plain ArrayList is enough: the runner calls onCompleted only from the caller's thread.
        List<Thread> callbackThreads = new ArrayList<>();

        runner(3, false).runAll(
                List.of(FakeComputation.quick("a", 1, tracker), FakeComputation.quick("b", 1, tracker)),
                SCOPE, result -> callbackThreads.add(Thread.currentThread()));

        assertThat(callbackThreads).hasSize(2).containsOnly(caller);
    }
}
