package dev.parallelledger.batch.parallel;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dev.parallelledger.api.ComputationResult;
import dev.parallelledger.api.LedgerComputation;
import dev.parallelledger.api.RunScope;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

/**
 * Runs the computations as the plan says: at most N at a time, in the plan's order, fail-fast.
 * <ul>
 *   <li>Each computation runs in its own virtual thread: the threads only wait for Spark and SQL Server,
 *       so they cost almost nothing.</li>
 *   <li>Only the job thread starts computations: first up to the limit, then a new one each time one finishes.
 *       So the plan's order is respected, and the limit protects the database.</li>
 *   <li>Results are taken in completion order. At the first failure the running computations are cancelled
 *       (their Spark jobs stopped, their threads interrupted), the pending ones are never started,
 *       and the step fails.</li>
 *   <li>The executor is closed with try-with-resources: close() waits for every thread, cancelled ones
 *       included, so nothing is still writing when the step reports its status.</li>
 * </ul>
 * With a limit of 1 the same code runs the computations one after another (serial plan).
 * <p>
 * Why not a Semaphore acquired inside each thread: the threads race to acquire(), so a computation
 * could take a permit before one submitted earlier (it happened in a test run).
 * Java 25 also has structured concurrency (StructuredTaskScope), but it is still a preview API.
 */
public class ParallelComputationRunner {

    private static final Logger log = LoggerFactory.getLogger(ParallelComputationRunner.class);

    private final ExecutionPolicy policy;

    public ParallelComputationRunner(ExecutionPolicy policy) {
        this.policy = policy;
    }

    /**
     * Runs all computations and returns their results.
     *
     * @param onCompleted called for each successful result, in the job thread, as soon as it is available
     */
    public List<ComputationResult> runAll(List<LedgerComputation> computations, RunScope scope,
                                          Consumer<ComputationResult> onCompleted) {
        ExecutionPlan plan = policy.plan(computations);
        log.info(MILESTONE, "Running {} computations {} ({}): {}",
                computations.size(), plan.parallel() ? "in parallel" : "in series", plan.reason(),
                plan.order().stream().map(LedgerComputation::name).toList());

        Iterator<LedgerComputation> pending = plan.order().iterator();
        // Only the job thread reads and changes these two: no synchronization needed.
        Map<Future<ComputationResult>, LedgerComputation> running = new HashMap<>();
        List<ComputationResult> results = new ArrayList<>();

        try (ExecutorService executor = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("calc-", 1).factory())) {
            //ExecutorCompletionService It wraps an executor and gives me the futures in completion order
            CompletionService<ComputationResult> completion = new ExecutorCompletionService<>(executor);
            while (running.size() < plan.maxConcurrent() && pending.hasNext()) {
                start(completion, running, pending.next(), scope);
            }
            while (!running.isEmpty()) {
                Future<ComputationResult> done = completion.take();    // the next one to finish, whichever it is
                LedgerComputation finished = running.remove(done);
                ComputationResult result;
                try {
                    result = done.get();                               // already finished: does not wait
                } catch (ExecutionException e) {
                    cancelAll(running);                                // the pending ones are never started
                    throw new ComputationFailedException(finished.name(), e.getCause());
                }
                if (pending.hasNext()) {
                    start(completion, running, pending.next(), scope);  // a slot is free: next one in plan order
                }
                //callback: records each result in the audit table as soon as it finishes,
                // even if a later computation fails
                onCompleted.accept(result);
                results.add(result);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the computations", e);
        }
        return results;
    }

    private static void start(CompletionService<ComputationResult> completion,
                              Map<Future<ComputationResult>, LedgerComputation> running,
                              LedgerComputation computation, RunScope scope) {
        running.put(completion.submit(() -> runOne(computation, scope)), computation);
    }

    private static void cancelAll(Map<Future<ComputationResult>, LedgerComputation> running) {
        running.forEach((future, computation) -> {
            computation.cancel();       // stops its Spark jobs: an interrupt alone would not
            future.cancel(true);        // interrupts its thread
            log.warn("Cancelled {} after a failure", computation.name());
        });
    }

    private static ComputationResult runOne(LedgerComputation computation, RunScope scope) {
        log.info("Starting {}", computation.name());
        ComputationResult result = computation.run(scope);
        log.info(MILESTONE, "{} done: {} rows in {} s",
                result.name(), result.rowsWritten(), String.format("%.1f", result.duration().toMillis() / 1000.0));
        return result;
    }
}
