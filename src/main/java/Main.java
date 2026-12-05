import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Worker entry point: loads the job's CSV file into MySQL, then exits with a code
 * the status tracker can read. Exit code meanings were set by the ticket owner.
 */
public class Main {

    private static final long SHUTDOWN_WAIT_SECONDS = 25L;

    @FunctionalInterface
    interface InputOpener {
        InputStream open(WorkerConfig config) throws IOException;
    }

    @FunctionalInterface
    interface ConnectionFactory {
        Connection open(WorkerConfig config) throws SQLException;
    }

    public static void main(String[] args) {
        ShutdownSignal shutdownSignal = new ShutdownSignal();
        CountDownLatch finished = new CountDownLatch(1);
        AtomicInteger exitCodeHolder = new AtomicInteger(ExitCode.RETRYABLE_FAILURE.code());
        Thread shutdownHook = new Thread(() -> {
            shutdownSignal.requestShutdown();
            int shutdownExitCode = ExitCode.RETRYABLE_FAILURE.code();
            try {
                if (finished.await(SHUTDOWN_WAIT_SECONDS, TimeUnit.SECONDS)) {
                    shutdownExitCode = exitCodeHolder.get();
                }
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            Runtime.getRuntime().halt(shutdownExitCode);
        }, "graceful-shutdown");
        Runtime.getRuntime().addShutdownHook(shutdownHook);

        int exitCode;
        try {
            exitCode = run(System.getenv(), shutdownSignal);
            exitCodeHolder.set(exitCode);
        } finally {
            finished.countDown();
        }
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // The shutdown hook owns the exit code once JVM shutdown starts.
            return;
        }
        System.exit(exitCode);
    }

    /** Does the whole job and returns the exit code; separate from main so tests can call it. */
    static int run(Map<String, String> env) {
        return run(env, new ShutdownSignal());
    }

    static int run(Map<String, String> env, ShutdownSignal shutdownSignal) {
        return run(env, shutdownSignal, Main::openDefaultInput, Main::openDefaultConnection, new AccountPaymentStore());
    }

    static int run(
            Map<String, String> env,
            ShutdownSignal shutdownSignal,
            InputOpener inputOpener,
            ConnectionFactory connectionFactory,
            AccountPaymentStore store) {
        try {
            WorkerConfig config = WorkerConfig.fromEnv(env);
            StepRetrier retrier = new StepRetrier(config.stepMaxRetries(), config.stepRetryDelayMs(), shutdownSignal);
            LoadProgress progress = load(config, shutdownSignal, inputOpener, connectionFactory, store, retrier);
            System.out.println("Job " + config.jobId() + ": read " + progress.recordsRead()
                    + ", inserted " + progress.recordsInserted()
                    + ", failed " + progress.recordsFailed());
            return ExitCode.SUCCESS.code();
        } catch (GracefulShutdownException e) {
            LoadProgress checkpoint = e.progress();
            String offsetText = checkpoint == null ? "none" : Long.toString(checkpoint.checkpointOffset());
            System.err.println("Shutdown requested during step " + e.step()
                    + "; committed checkpoint_offset=" + offsetText);
            return ExitCode.RETRYABLE_FAILURE.code();
        } catch (WorkerInputException e) {
            System.err.println("Input error: " + e.getMessage());
            return ExitCode.PERMANENT_FAILURE.code();
        } catch (IOException e) {
            if (shutdownSignal.isShutdownRequested(e)) {
                System.err.println("Input interrupted during shutdown: " + e.getMessage());
                return ExitCode.RETRYABLE_FAILURE.code();
            }
            System.err.println("Input error: could not read input: " + e);
            return e instanceof RetryableStorageException
                    ? ExitCode.RETRYABLE_FAILURE.code() : ExitCode.PERMANENT_FAILURE.code();
        } catch (SQLException e) {
            System.err.println("Database error: " + e);
            return ExitCode.RETRYABLE_FAILURE.code();
        }
    }

    private static LoadProgress load(
            WorkerConfig config,
            ShutdownSignal shutdownSignal,
            InputOpener inputOpener,
            ConnectionFactory connectionFactory,
            AccountPaymentStore store,
            StepRetrier retrier) throws IOException, SQLException {
        // Open the input stream and check the header before connecting, so bad input never touches the database.
        BufferedReader[] readerHolder = {openValidatedReader(config, inputOpener, retrier, shutdownSignal)};
        CsvLoader loader = null;
        Connection initialConnection = null;
        try {
            CsvLoader.ConnectionSupplier connectionSupplier = () -> connectionFactory.open(config);
            initialConnection = retrier.runDatabase(WorkerStep.LOAD, connectionSupplier::get);
            CsvLoader activeLoader = new CsvLoader(
                    initialConnection, connectionSupplier, store, config.jobId(),
                    config.batchSize(), shutdownSignal, retrier);
            loader = activeLoader;

            LoadProgress progress = retrier.runStreamedLoad(WorkerStep.LOAD, () -> {
                if (readerHolder[0] == null) {
                    readerHolder[0] = openValidatedReaderOnce(config, inputOpener, shutdownSignal);
                }
                try {
                    return activeLoader.load(readerHolder[0]);
                } catch (RetryableStorageException e) {
                    closeQuietly(readerHolder[0]);
                    readerHolder[0] = null;
                    throw e;
                }
            });

            retrier.runDatabase(WorkerStep.VERIFY, () -> {
                verifyWithReconnect(activeLoader, connectionSupplier, store, config.jobId(), progress);
                return null;
            });
            return progress;
        } finally {
            closeQuietly(readerHolder[0]);
            Connection activeConnection = loader != null ? loader.connection() : initialConnection;
            closeQuietly(activeConnection);
        }
    }

    private static BufferedReader openValidatedReader(
            WorkerConfig config, InputOpener inputOpener, StepRetrier retrier, ShutdownSignal shutdownSignal)
            throws IOException {
        InputStream initialStream = retrier.runStorage(WorkerStep.FETCH, () -> inputOpener.open(config));
        BufferedReader[] currentReader = {toUtf8Reader(initialStream, shutdownSignal)};
        try {
            retrier.runStorage(WorkerStep.VALIDATE, () -> {
                if (currentReader[0] == null) {
                    currentReader[0] = toUtf8Reader(inputOpener.open(config), shutdownSignal);
                }
                try {
                    validateHeader(currentReader[0], shutdownSignal);
                    return null;
                } catch (RetryableStorageException e) {
                    closeQuietly(currentReader[0]);
                    currentReader[0] = null;
                    throw e;
                }
            });
            BufferedReader validated = currentReader[0];
            currentReader[0] = null;
            return validated;
        } finally {
            closeQuietly(currentReader[0]);
        }
    }

    private static BufferedReader openValidatedReaderOnce(
            WorkerConfig config, InputOpener inputOpener, ShutdownSignal shutdownSignal) throws IOException {
        BufferedReader reader = toUtf8Reader(inputOpener.open(config), shutdownSignal);
        try {
            validateHeader(reader, shutdownSignal);
            return reader;
        } catch (RuntimeException | IOException e) {
            closeQuietly(reader);
            throw e;
        }
    }

    private static void verifyWithReconnect(
            CsvLoader loader,
            CsvLoader.ConnectionSupplier connectionSupplier,
            AccountPaymentStore store,
            String jobId,
            LoadProgress expected) throws SQLException {
        Connection connection = loader.connection();
        try {
            if (connection.isClosed() || !connection.isValid(2)) {
                connection = connectionSupplier.get();
            }
        } catch (SQLException e) {
            closeQuietly(connection);
            connection = connectionSupplier.get();
        }
        try {
            store.verifyProgress(connection, jobId, expected);
        } finally {
            if (connection != loader.connection()) {
                closeQuietly(connection);
            }
        }
    }

    private static void validateHeader(BufferedReader reader, ShutdownSignal shutdownSignal) throws IOException {
        String header = reader.readLine();
        if (shutdownSignal.isShutdownRequested()) {
            throw new GracefulShutdownException(WorkerStep.VALIDATE, null);
        }
        CsvRowParser.requireValidHeader(header);
    }

    private static BufferedReader toUtf8Reader(InputStream input, ShutdownSignal shutdownSignal) {
        // Cancel the underlying read without taking the BufferedReader's lock or interrupting JDBC work.
        Runnable cancel = input instanceof S3Storage.ClosingS3Stream s3Input
                ? s3Input::abort
                : () -> closeQuietly(input);
        BufferedReader reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8)) {
            @Override
            public void close() throws IOException {
                try {
                    super.close();
                } finally {
                    shutdownSignal.clearInputCancellation(cancel);
                }
            }
        };
        shutdownSignal.registerInputCancellation(cancel);
        return reader;
    }

    private static InputStream openDefaultInput(WorkerConfig config) throws IOException {
        return config.usesS3()
                ? S3Storage.open(config.s3(), config.objectKey())
                : Files.newInputStream(config.file());
    }

    private static Connection openDefaultConnection(WorkerConfig config) throws SQLException {
        return DriverManager.getConnection(config.jdbcUrl(), config.dbUser(), config.dbPassword());
    }

    private static void closeQuietly(Closeable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (IOException ignored) {
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException ignored) {
        }
    }
}
