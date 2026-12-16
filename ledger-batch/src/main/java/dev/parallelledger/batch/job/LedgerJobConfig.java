package dev.parallelledger.batch.job;

import java.util.List;
import java.util.Map;

import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import dev.parallelledger.api.LedgerComputation;
import dev.parallelledger.api.RunResources;
import dev.parallelledger.api.RunScope;
import dev.parallelledger.batch.parallel.ExecutionPolicy;
import dev.parallelledger.batch.parallel.OrchestrationProperties;
import dev.parallelledger.batch.parallel.ParallelComputationRunner;

import static dev.parallelledger.api.logging.LogMarkers.MILESTONE;

/**
 * The ledger job: validate parameters, prepare the output schema, check the source data,
 * run the computations, report.
 * Steps are tasklets without a transaction manager (Spring Batch 6): no database transaction
 * stays open around work that can take minutes.
 */
@Configuration(proxyBeanMethods = false)
public class LedgerJobConfig {

    private static final Logger log = LoggerFactory.getLogger(LedgerJobConfig.class);

    @Bean
    public Job ledgerJob(JobRepository jobRepository, Step ensureOutputSchema, Step checkSourceData,
                         Step checkDataQuality, Step runComputations, Step report) {
        // No incrementer: in Spring Batch 6 a job with an incrementer ignores the parameters given at launch.
        // The launcher in ledger-app adds a unique run.at parameter instead, so every launch is a new instance.
        return new JobBuilder("ledgerJob", jobRepository)
                .validator(new LedgerJobParametersValidator())
                .start(ensureOutputSchema)
                .next(checkSourceData)
                .next(checkDataQuality)
                .next(runComputations)
                .next(report)
                .build();
    }

    /** Step 1: creates the output tables if they are missing (idempotent). */
    @Bean
    public Step ensureOutputSchema(JobRepository jobRepository, DataSource dataSource) {
        return new StepBuilder("ensureOutputSchema", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    new ResourceDatabasePopulator(new ClassPathResource("db/output-schema.sql")).execute(dataSource);
                    return RepeatStatus.FINISHED;
                })
                .build();
    }

    /** Step 2: source tables filled and consistent. */
    @Bean
    public Step checkSourceData(JobRepository jobRepository, SourceDataChecks checks) {
        return new StepBuilder("checkSourceData", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    checks.checkSourceData(parameters(chunkContext));
                    return RepeatStatus.FINISHED;
                })
                .build();
    }

    /** Step 3: balanced entries and exchange rates present. */
    @Bean
    public Step checkDataQuality(JobRepository jobRepository, SourceDataChecks checks) {
        return new StepBuilder("checkDataQuality", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    checks.checkDataQuality(parameters(chunkContext));
                    return RepeatStatus.FINISHED;
                })
                .build();
    }

    /**
     * Step 4: reads the source data once, then runs the computations (in parallel or in series,
     * as the policy decides). Each finished computation is written to the audit table right away.
     * The batch module only sees the interfaces: the Spark implementations come from ledger-etl.
     */
    @Bean
    public Step runComputations(JobRepository jobRepository, RunResources resources,
                                List<LedgerComputation> computations, ParallelComputationRunner runner,
                                AuditRecorder audit) {
        return new StepBuilder("runComputations", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    RunScope scope = parameters(chunkContext);//FULL or UPDATE, month to recompute in UPDATE mode, more filetre nonmadatory entity code
                    long jobExecutionId = jobExecutionId(chunkContext);
                    resources.prepare(scope);
                    try {
                        runner.runAll(computations, scope, result -> audit.record(jobExecutionId, scope, result));
                    } finally {
                        resources.release();   // free the cached data even when a computation fails
                    }
                    return RepeatStatus.FINISHED;
                })
                .build();
    }

    /** Step 5: what each computation wrote, read back from the audit table. */
    @Bean
    public Step report(JobRepository jobRepository, AuditRecorder audit) {
        return new StepBuilder("report", jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    List<Map<String, Object>> rows = audit.results(jobExecutionId(chunkContext));
                    long total = 0;
                    for (Map<String, Object> row : rows) {
                        long written = ((Number) row.get("rows_written")).longValue();
                        long millis = ((Number) row.get("duration_ms")).longValue();
                        total += written;
                        log.info(MILESTONE, "{} {} rows in {} s",
                                String.format("%-18s", row.get("computation")), written,
                                String.format("%.1f", millis / 1000.0));
                    }
                    log.info(MILESTONE, "Total: {} rows written by {} computations", total, rows.size());
                    return RepeatStatus.FINISHED;
                })
                .build();
    }

    /** The heap limit is read here, so the policy itself stays plain Java and easy to test. */
    @Bean
    public ExecutionPolicy executionPolicy(OrchestrationProperties properties) {
        return new ExecutionPolicy(properties, Runtime.getRuntime().maxMemory());
    }

    @Bean
    public ParallelComputationRunner parallelComputationRunner(ExecutionPolicy policy) {
        return new ParallelComputationRunner(policy);
    }

    private static RunScope parameters(ChunkContext chunkContext) throws Exception {
        return LedgerJobParameters.parse(chunkContext.getStepContext().getStepExecution().getJobParameters());
    }

    private static long jobExecutionId(ChunkContext chunkContext) {
        return chunkContext.getStepContext().getStepExecution().getJobExecution().getId();
    }
}
