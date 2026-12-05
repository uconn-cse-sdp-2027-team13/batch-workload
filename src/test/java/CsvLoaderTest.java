import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CsvLoaderTest {

    /** A real store that also remembers the checkpoint saved by each batch. */
    private static class RecordingStore extends AccountPaymentStore {
        final List<Long> savedCheckpoints = new ArrayList<>();

        @Override
        void saveProgress(Connection connection, String jobId, LoadProgress progress) throws SQLException {
            savedCheckpoints.add(progress.checkpointOffset());
            super.saveProgress(connection, jobId, progress);
        }
    }

    // Spec test case 1: 2,500 lines with batch size 1,000 is 3 batches.
    @Test
    void commitsOneBatchPerBatchSizeLines() throws Exception {
        String csvData = sampleCsvRows(2500);
        RecordingStore store = new RecordingStore();

        try (TestDatabase db = new TestDatabase();
             Connection connection = DriverManager.getConnection(db.url, TestDatabase.USER, TestDatabase.PASSWORD)) {
            db.execute("INSERT INTO job (job_id) VALUES ('job-1')");
            new CsvLoader(connection, store, "job-1", 1000)
                    .load(new BufferedReader(new StringReader(csvData)));
        }

        assertEquals(List.of(1000L, 2000L, 2500L), store.savedCheckpoints);
    }

    @Test
    void retriesTransientCommitBatchSqlExceptionAndRecoversWithoutDuplicates() throws Exception {
        String csvData = sampleCsvRows(1500);
        ByteArrayOutputStream logs = new ByteArrayOutputStream();
        ShutdownSignal shutdown = new ShutdownSignal();
        StepRetrier retrier = new StepRetrier(
                3, 0L, shutdown, ms -> {}, new PrintStream(logs, true, StandardCharsets.UTF_8));
        AtomicInteger commitFailuresRemaining = new AtomicInteger(2);
        AccountPaymentStore flakyStore = new AccountPaymentStore() {
            @Override
            void saveProgress(Connection connection, String jobId, LoadProgress progress) throws SQLException {
                if (progress.checkpointOffset() == 1000L && commitFailuresRemaining.getAndDecrement() > 0) {
                    throw new SQLException("transient deadlock");
                }
                super.saveProgress(connection, jobId, progress);
            }
        };

        try (TestDatabase db = new TestDatabase();
             Connection connection = DriverManager.getConnection(db.url, TestDatabase.USER, TestDatabase.PASSWORD)) {
            db.execute("INSERT INTO job (job_id) VALUES ('job-1')");
            LoadProgress finalProgress = new CsvLoader(connection, flakyStore, "job-1", 1000, shutdown, retrier)
                    .load(new BufferedReader(new StringReader(csvData)));

            assertEquals(new LoadProgress(1500, 1500, 0, 1500), finalProgress);
            assertEquals(1500, db.count("SELECT COUNT(*) FROM account_payment"));
            assertEquals(finalProgress, db.progress("job-1"));
        }

        String logOutput = logs.toString(StandardCharsets.UTF_8);
        assertTrue(logOutput.contains("Step LOAD failed on attempt 1/4 (retry 1/3): SQLException: transient deadlock"));
        assertTrue(logOutput.contains("Step LOAD failed on attempt 2/4 (retry 2/3): SQLException: transient deadlock"));
    }

    @Test
    void gracefulShutdownFinishesActiveBatchAndPersistsCheckpoint() throws Exception {
        String csvData = sampleCsvRows(2500);
        ShutdownSignal shutdown = new ShutdownSignal();
        StepRetrier retrier = new StepRetrier(2, 0L, shutdown);
        AccountPaymentStore triggerShutdownOnBatchTwo = new AccountPaymentStore() {
            @Override
            void saveProgress(Connection connection, String jobId, LoadProgress progress) throws SQLException {
                if (progress.checkpointOffset() == 2000L) {
                    shutdown.requestShutdown();
                }
                super.saveProgress(connection, jobId, progress);
            }
        };

        try (TestDatabase db = new TestDatabase();
             Connection connection = DriverManager.getConnection(db.url, TestDatabase.USER, TestDatabase.PASSWORD)) {
            db.execute("INSERT INTO job (job_id) VALUES ('job-1')");
            CsvLoader loader = new CsvLoader(
                    connection, triggerShutdownOnBatchTwo, "job-1", 1000, shutdown, retrier);

            GracefulShutdownException ex = assertThrows(GracefulShutdownException.class,
                    () -> loader.load(new BufferedReader(new StringReader(csvData))));

            assertEquals(new LoadProgress(2000, 2000, 0, 2000), ex.progress());
            assertEquals(2000, db.count("SELECT COUNT(*) FROM account_payment"));
            assertEquals(new LoadProgress(2000, 2000, 0, 2000), db.progress("job-1"));
        }
    }

    private static String sampleCsvRows(int count) {
        StringBuilder csvData = new StringBuilder(); // data rows only; the header was already read
        for (int i = 1; i <= count; i++) {
            csvData.append("ACC-").append(i).append(",u").append(i).append("@example.com,2026-12-01,1.00\n");
        }
        return csvData.toString();
    }
}
