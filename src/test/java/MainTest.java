import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** End-to-end tests: real CSV file on disk, in-memory database, check the exit code and the tables. */
class MainTest {

    private static final String JOB_ID = "job-1";

    @TempDir
    Path tempDir;

    private TestDatabase db;

    @BeforeEach
    void setUp() throws Exception {
        db = new TestDatabase();
        db.execute("INSERT INTO job (job_id) VALUES ('" + JOB_ID + "')");
    }

    @AfterEach
    void tearDown() throws Exception {
        db.close();
    }

    // Spec test case 1
    @Test
    void loadsAllRowsAndRecordsProgress() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 2500));

        int exitCode = Main.run(env(csv, db.url));

        assertEquals(ExitCode.SUCCESS.code(), exitCode);
        assertEquals(2500, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(2500, 2500, 0, 2500), db.progress(JOB_ID));
    }

    // Spec test case 2
    @Test
    void wrongHeaderLoadsNothingAndExits20() throws Exception {
        Path csv = writeCsv("email,account_number,payment_due_date,payment_amount", validRows(1, 10));

        int exitCode = Main.run(env(csv, db.url));

        assertEquals(ExitCode.PERMANENT_FAILURE.code(), exitCode);
        assertEquals(0, db.count("SELECT COUNT(*) FROM account_payment"));
        assertNull(db.progress(JOB_ID));
    }

    // Spec test case 3
    @Test
    void retryResumesFromCheckpointWithoutDuplicates() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 2500));
        // An earlier attempt committed the first batch (rows 1 to 1,000) and then died.
        Path firstThousand = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 1000));
        assertEquals(ExitCode.SUCCESS.code(), Main.run(env(firstThousand, db.url)));
        assertEquals(new LoadProgress(1000, 1000, 0, 1000), db.progress(JOB_ID));

        int exitCode = Main.run(env(csv, db.url));

        assertEquals(ExitCode.SUCCESS.code(), exitCode);
        assertEquals(2500, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(2500, 2500, 0, 2500), db.progress(JOB_ID));
    }

    @Test
    void badRowsAreSkippedAndCounted() throws Exception {
        List<String> rows = validRows(1, 5);
        rows.set(1, "ACC-2,,2026-12-01,10.00");          // empty email
        rows.set(3, "ACC-4,a@example.com,not-a-date,5.00"); // unparseable date
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, rows);

        int exitCode = Main.run(env(csv, db.url));

        assertEquals(ExitCode.SUCCESS.code(), exitCode);
        assertEquals(3, db.count("SELECT COUNT(*) FROM account_payment"));
        // line_number keeps the row's position in the file, even when rows before it were bad.
        assertEquals(1, db.count("SELECT COUNT(*) FROM account_payment WHERE line_number = 5"));
        assertEquals(new LoadProgress(5, 3, 2, 5), db.progress(JOB_ID));
    }

    @Test
    void failedBatchRollsBackRowsAndProgressTogether() throws Exception {
        // Plant a row at line 2,100 so batch 3 (lines 2,001 to 2,500) hits a duplicate key and fails.
        db.execute("INSERT INTO account_payment (job_id, line_number, account_number, payment_amount)"
                + " VALUES ('" + JOB_ID + "', 2100, 'PLANTED', 1.00)");
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 2500));

        int exitCode = Main.run(env(csv, db.url));

        assertEquals(ExitCode.RETRYABLE_FAILURE.code(), exitCode);
        // Batches 1 and 2 stayed committed; none of batch 3's rows or its progress update survived.
        assertEquals(2000 + 1, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(2000, 2000, 0, 2000), db.progress(JOB_ID));
    }

    @Test
    void missingFileExits20() {
        int exitCode = Main.run(env(tempDir.resolve("does-not-exist.csv"), db.url));

        assertEquals(ExitCode.PERMANENT_FAILURE.code(), exitCode);
    }

    @Test
    void missingEnvVarExits20() throws Exception {
        Map<String, String> env = env(writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 1)), db.url);
        env.remove("JDBC_URL");

        assertEquals(ExitCode.PERMANENT_FAILURE.code(), Main.run(env));
    }

    @Test
    void unreachableDatabaseExits10() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 1));
        // Nothing listens on port 1, so the connection is refused.
        String unreachable = "jdbc:h2:tcp://localhost:1/nothing-here";

        assertEquals(ExitCode.RETRYABLE_FAILURE.code(), Main.run(env(csv, unreachable)));
    }

    @Test
    void transientStorageFetchAndSocketTimeoutsRecoverAndFinishJob() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 2500));
        Map<String, String> env = env(csv, db.url);
        env.put("STEP_MAX_RETRIES", "3");
        env.put("STEP_RETRY_DELAY_MS", "0");

        AtomicInteger openAttempts = new AtomicInteger();
        Main.InputOpener flakyOpener = cfg -> {
            int call = openAttempts.incrementAndGet();
            if (call == 1) {
                throw new RetryableStorageException("transient S3 503 on open", null);
            }
            if (call == 2) {
                throw storageSocketTimeout();
            }
            InputStream fileStream = Files.newInputStream(csv);
            if (call == 3) {
                // Time out after yielding enough bytes for the header and first batch.
                return new FailingAfterBytesStream(fileStream, 90_000);
            }
            return fileStream;
        };

        int exitCode = Main.run(
                env,
                new ShutdownSignal(),
                flakyOpener,
                cfg -> DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword()),
                new AccountPaymentStore());

        assertEquals(ExitCode.SUCCESS.code(), exitCode);
        assertEquals(4, openAttempts.get());
        assertEquals(2500, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(2500, 2500, 0, 2500), db.progress(JOB_ID));
    }

    @Test
    void storageFailureExhaustingMaxRetriesExits10() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 10));
        Map<String, String> env = env(csv, db.url);
        env.put("STEP_MAX_RETRIES", "2");
        env.put("STEP_RETRY_DELAY_MS", "0");

        AtomicInteger openAttempts = new AtomicInteger();
        Main.InputOpener failingOpener = cfg -> {
            openAttempts.incrementAndGet();
            throw new RetryableStorageException("persistent S3 outage", null);
        };

        int exitCode = Main.run(
                env,
                new ShutdownSignal(),
                failingOpener,
                cfg -> DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword()),
                new AccountPaymentStore());

        assertEquals(ExitCode.RETRYABLE_FAILURE.code(), exitCode);
        assertEquals(3, openAttempts.get());
        assertEquals(0, db.count("SELECT COUNT(*) FROM account_payment"));
    }

    @Test
    void badHeaderExits20ImmediatelyWithoutRetrying() throws Exception {
        Path csv = writeCsv("wrong,header", validRows(1, 5));
        Map<String, String> env = env(csv, db.url);
        env.put("STEP_MAX_RETRIES", "3");
        env.put("STEP_RETRY_DELAY_MS", "0");

        AtomicInteger openAttempts = new AtomicInteger();
        int exitCode = Main.run(
                env,
                new ShutdownSignal(),
                cfg -> {
                    openAttempts.incrementAndGet();
                    return Files.newInputStream(csv);
                },
                cfg -> DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword()),
                new AccountPaymentStore());

        assertEquals(ExitCode.PERMANENT_FAILURE.code(), exitCode);
        assertEquals(1, openAttempts.get());
    }

    @Test
    void transientValidateHeaderReadErrorRecoversOnRetry() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 5));
        Map<String, String> env = env(csv, db.url);
        env.put("STEP_MAX_RETRIES", "2");
        env.put("STEP_RETRY_DELAY_MS", "0");

        AtomicInteger openAttempts = new AtomicInteger();
        Main.InputOpener flakyHeaderOpener = cfg -> {
            if (openAttempts.incrementAndGet() == 1) {
                return new FailingAfterBytesStream(Files.newInputStream(csv), 10);
            }
            return Files.newInputStream(csv);
        };

        int exitCode = Main.run(
                env,
                new ShutdownSignal(),
                flakyHeaderOpener,
                cfg -> DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword()),
                new AccountPaymentStore());

        assertEquals(ExitCode.SUCCESS.code(), exitCode);
        assertEquals(2, openAttempts.get());
        assertEquals(5, db.count("SELECT COUNT(*) FROM account_payment"));
    }

    @Test
    void transientDatabaseConnectionAndVerifyErrorsRecover() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 1500));
        Map<String, String> env = env(csv, db.url);
        env.put("STEP_MAX_RETRIES", "3");
        env.put("STEP_RETRY_DELAY_MS", "0");

        AtomicInteger connectAttempts = new AtomicInteger();
        AtomicInteger verifyAttempts = new AtomicInteger();
        AccountPaymentStore flakyVerifyStore = new AccountPaymentStore() {
            @Override
            void verifyProgress(Connection connection, String jobId, LoadProgress expected) throws SQLException {
                if (verifyAttempts.incrementAndGet() == 1) {
                    throw new SQLException("transient verify blip");
                }
                super.verifyProgress(connection, jobId, expected);
            }
        };

        int exitCode = Main.run(
                env,
                new ShutdownSignal(),
                cfg -> Files.newInputStream(csv),
                cfg -> {
                    if (connectAttempts.incrementAndGet() <= 2) {
                        throw new SQLException("transient connect failure");
                    }
                    return DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword());
                },
                flakyVerifyStore);

        assertEquals(ExitCode.SUCCESS.code(), exitCode);
        assertEquals(3, connectAttempts.get());
        assertEquals(2, verifyAttempts.get());
        assertEquals(1500, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(1500, 1500, 0, 1500), db.progress(JOB_ID));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void commitConnectionLossRecoversWithOneRetry(boolean committedBeforeDisconnect) throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 1500));
        Map<String, String> env = env(csv, db.url);
        env.put("STEP_MAX_RETRIES", "1");
        env.put("STEP_RETRY_DELAY_MS", "0");
        AtomicInteger connectAttempts = new AtomicInteger();

        int exitCode = Main.run(
                env,
                new ShutdownSignal(),
                cfg -> Files.newInputStream(csv),
                cfg -> {
                    Connection connection = DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword());
                    if (connectAttempts.incrementAndGet() != 1) {
                        return connection;
                    }
                    return (Connection) Proxy.newProxyInstance(
                            Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                                if (method.getName().equals("commit")) {
                                    if (committedBeforeDisconnect) {
                                        connection.commit();
                                    }
                                    connection.close();
                                    throw new SQLRecoverableException("Connection lost during commit", "08007");
                                }
                                try {
                                    return method.invoke(connection, args);
                                } catch (InvocationTargetException e) {
                                    throw e.getCause();
                                }
                            });
                },
                new AccountPaymentStore());

        assertEquals(ExitCode.SUCCESS.code(), exitCode);
        assertEquals(2, connectAttempts.get());
        assertEquals(1500, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(1500, 1500, 0, 1500), db.progress(JOB_ID));
    }

    @Test
    void shutdownCancelsBlockedReadAndCommitsPartialBatch() throws Exception {
        String csv = CsvRowParser.EXPECTED_HEADER + "\n" + validRows(1, 1).get(0) + "\n";
        CountDownLatch readBlocked = new CountDownLatch(1);
        CountDownLatch inputClosed = new CountDownLatch(1);
        InputStream blockedInput = new FilterInputStream(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8))) {
            @Override
            public int read(byte[] bytes, int offset, int length) throws IOException {
                int count = super.read(bytes, offset, length);
                if (count >= 0) {
                    return count;
                }

                readBlocked.countDown();
                try {
                    if (!inputClosed.await(10, TimeUnit.SECONDS)) {
                        throw new IOException("Test input was never closed");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Test thread interrupted", e);
                }
                throw new RetryableStorageException("Input was closed", null);
            }

            @Override
            public void close() {
                inputClosed.countDown();
            }
        };

        ShutdownSignal shutdown = new ShutdownSignal();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            Future<Integer> exitCode = worker.submit(() -> Main.run(
                    env(tempDir.resolve("unused.csv"), db.url),
                    shutdown,
                    cfg -> blockedInput,
                    cfg -> DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword()),
                    new AccountPaymentStore()));

            assertTrue(readBlocked.await(5, TimeUnit.SECONDS), "worker reached the blocking read");
            shutdown.requestShutdown();

            assertEquals(ExitCode.RETRYABLE_FAILURE.code(), exitCode.get(5, TimeUnit.SECONDS));
            assertEquals(1, db.count("SELECT COUNT(*) FROM account_payment"));
            assertEquals(new LoadProgress(1, 1, 0, 1), db.progress(JOB_ID));
        } finally {
            blockedInput.close();
            worker.shutdownNow();
        }
    }

    @Test
    void shutdownMidLoadCommitsCheckpointAndResumesToCompletion() throws Exception {
        Path csv = writeCsv(CsvRowParser.EXPECTED_HEADER, validRows(1, 2500));
        Map<String, String> env = env(csv, db.url);
        env.put("STEP_RETRY_DELAY_MS", "0");

        ShutdownSignal shutdown = new ShutdownSignal();
        AccountPaymentStore stopAfterFirstBatch = new AccountPaymentStore() {
            @Override
            void saveProgress(Connection connection, String jobId, LoadProgress progress) throws SQLException {
                if (progress.checkpointOffset() == 1000L) {
                    shutdown.requestShutdown();
                }
                super.saveProgress(connection, jobId, progress);
            }
        };

        int firstExit = Main.run(
                env,
                shutdown,
                cfg -> Files.newInputStream(csv),
                cfg -> DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword()),
                stopAfterFirstBatch);

        assertEquals(ExitCode.RETRYABLE_FAILURE.code(), firstExit);
        assertEquals(1000, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(1000, 1000, 0, 1000), db.progress(JOB_ID));

        int resumedExit = Main.run(env);

        assertEquals(ExitCode.SUCCESS.code(), resumedExit);
        assertEquals(2500, db.count("SELECT COUNT(*) FROM account_payment"));
        assertEquals(new LoadProgress(2500, 2500, 0, 2500), db.progress(JOB_ID));
    }

    @Test
    void threadInterruptMidBatchFlushesPendingBatchAndExits10() throws Exception {
        List<String> rows = validRows(1, 2500);
        StringBuilder content = new StringBuilder(CsvRowParser.EXPECTED_HEADER).append('\n');
        rows.forEach(r -> content.append(r).append('\n'));
        byte[] bytes = content.toString().getBytes(StandardCharsets.UTF_8);

        Map<String, String> env = env(tempDir.resolve("unused.csv"), db.url);
        env.put("STEP_RETRY_DELAY_MS", "0");

        // Interrupt the current worker thread mid-batch (after 400 lines) while streaming.
        InputStream interruptingStream = new FilterInputStream(new ByteArrayInputStream(bytes)) {
            private int newlines;
            private boolean interrupted;

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int n = super.read(b, off, len);
                if (n > 0 && !interrupted) {
                    for (int i = 0; i < n; i++) {
                        if (b[off + i] == '\n') {
                            newlines++;
                        }
                    }
                    if (newlines >= 400) {
                        interrupted = true;
                        Thread.currentThread().interrupt();
                    }
                }
                return n;
            }
        };

        try {
            int exitCode = Main.run(
                    env,
                    new ShutdownSignal(),
                    cfg -> interruptingStream,
                    cfg -> DriverManager.getConnection(cfg.jdbcUrl(), cfg.dbUser(), cfg.dbPassword()),
                    new AccountPaymentStore());

            assertEquals(ExitCode.RETRYABLE_FAILURE.code(), exitCode);
            LoadProgress saved = db.progress(JOB_ID);
            long count = db.count("SELECT COUNT(*) FROM account_payment");
            assertEquals(saved.recordsInserted(), count);
            assertEquals(saved.checkpointOffset(), count);
            assertEquals(true, count > 0 && count < 2500);
        } finally {
            Thread.interrupted();
        }
    }

    private static RetryableStorageException storageSocketTimeout() {
        return new RetryableStorageException("simulated S3 timeout", new SocketTimeoutException("Read timed out"));
    }

    private static final class FailingAfterBytesStream extends FilterInputStream {
        private final long maxBytes;
        private long readBytes;

        FailingAfterBytesStream(InputStream in, long maxBytes) {
            super(in);
            this.maxBytes = maxBytes;
        }

        @Override
        public int read() throws IOException {
            if (readBytes >= maxBytes) {
                throw storageSocketTimeout();
            }
            int value = super.read();
            if (value >= 0) {
                readBytes++;
            }
            return value;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (readBytes >= maxBytes) {
                throw storageSocketTimeout();
            }
            int allowed = (int) Math.min(len, maxBytes - readBytes);
            int n = super.read(b, off, allowed);
            if (n > 0) {
                readBytes += n;
            }
            return n;
        }
    }

    private Map<String, String> env(Path csv, String jdbcUrl) {
        Map<String, String> env = new HashMap<>();
        env.put("JOB_ID", JOB_ID);
        env.put("FILE_PATH", csv.toString());
        env.put("JDBC_URL", jdbcUrl);
        env.put("DB_USER", TestDatabase.USER);
        env.put("DB_PASSWORD", TestDatabase.PASSWORD);
        env.put("BATCH_SIZE", "1000");
        return env;
    }

    private Path writeCsv(String header, List<String> rows) throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add(header);
        lines.addAll(rows);
        Path file = Files.createTempFile(tempDir, "input", ".csv");
        Files.write(file, lines);
        return file;
    }

    private static List<String> validRows(int first, int last) {
        List<String> rows = new ArrayList<>();
        for (int i = first; i <= last; i++) {
            rows.add("ACC-" + i + ",user" + i + "@example.com,2026-12-01,12.34");
        }
        return rows;
    }
}
