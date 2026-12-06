package dev.parallelledger.etl.compute;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.stereotype.Component;

import dev.parallelledger.api.RunScope;
import dev.parallelledger.etl.io.JdbcOutputWriter;
import dev.parallelledger.etl.io.OutputTable;

/**
 * Every journal line with its amount in EUR: the detail-level output of the job (a fact table),
 * about 1 million rows in FULL mode, while the other computations write only aggregates.
 */
@Component
public class JournalLineEur extends SparkComputation {

    private static final OutputTable TABLE = new OutputTable("out.journal_line_eur", "period_month", RunScope::periodStart);

    public JournalLineEur(SparkSession spark, JdbcOutputWriter writer) {
        super(spark, writer);
    }

    @Override
    public String name() {
        return "journal-line-eur";
    }

    @Override
    public int weight() {
        return 4;   // by far the largest write: started first, so the others compute while it writes
    }

    @Override
    protected OutputTable table() {
        return TABLE;
    }

    @Override
    protected Dataset<Row> compute(RunScope scope) {
        return spark.sql(sql("journal-line-eur.sql"));
    }
}
