import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.PrintStream;
import java.nio.channels.ClosedByInterruptException;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Retries transient S3 and MySQL step failures up to {@code STEP_MAX_RETRIES} times
 * with exponential backoff before letting callers escalate to exit code 10.
 */
final class StepRetrier {

    static final long MAX_BACKOFF_MS = 60_000L;

    @FunctionalInterface
    interface StepAction<T, E extends Exception> {
        T execute() throws E;
    }

    @FunctionalInterface
    interface StreamLoadAction<T> {
        T execute() throws IOException, SQLException;
    }

    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    private final int maxRetries;
    private final long baseDelayMs;
    private final ShutdownSignal shutdownSignal;
    private final Sleeper sleeper;
    private final PrintStream log;

    StepRetrier(int maxRetries, long baseDelayMs, ShutdownSignal shutdownSignal) {
        this(maxRetries, baseDelayMs, shutdownSignal, shutdownSignal::awaitDelay, System.err);
    }

    StepRetrier(int maxRetries, long baseDelayMs, ShutdownSignal shutdownSignal, Sleeper sleeper, PrintStream log) {
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be non-negative: " + maxRetries);
        }
        if (baseDelayMs < 0) {
            throw new IllegalArgumentException("baseDelayMs must be non-negative: " + baseDelayMs);
        }
        this.maxRetries = maxRetries;
        this.baseDelayMs = baseDelayMs;
        this.shutdownSignal = Objects.requireNonNull(shutdownSignal, "shutdownSignal must not be null");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper must not be null");
        this.log = Objects.requireNonNull(log, "log must not be null");
    }

    static StepRetrier noRetries(ShutdownSignal shutdownSignal) {
        return new StepRetrier(0, 0L, shutdownSignal);
    }

    <T, E extends Exception> T run(WorkerStep step, StepAction<T, E> action) throws E {
        return execute(step, true, true, true, action);
    }

    <T, E extends Exception> T runStorage(WorkerStep step, StepAction<T, E> action) throws E {
        return execute(step, true, true, false, action);
    }

    <T> T runStreamedLoad(WorkerStep step, StreamLoadAction<T> action) throws IOException, SQLException {
        try {
            return execute(step, true, true, false, action::execute);
        } catch (IOException | SQLException | RuntimeException e) {
            throw e;
        } catch (Exception unexpected) {
            throw new IllegalStateException("Unexpected checked exception", unexpected);
        }
    }

    <T, E extends Exception> T runDatabase(WorkerStep step, StepAction<T, E> action) throws E {
        return execute(step, true, false, true, action);
    }

    <T, E extends Exception> T runCommit(WorkerStep step, StepAction<T, E> action) throws E {
        return execute(step, false, false, true, action);
    }

    private <T, E extends Exception> T execute(
            WorkerStep step,
            boolean checkShutdownBeforeAttempt,
            boolean retryStorageErrors,
            boolean retrySqlErrors,
            StepAction<T, E> action) throws E {
        Objects.requireNonNull(step, "step must not be null");
        int totalAttempts = maxRetries + 1;
        for (int attempt = 1; ; attempt++) {
            if ((checkShutdownBeforeAttempt || attempt > 1) && shutdownSignal.isShutdownRequested()) {
                throw new GracefulShutdownException(step, null);
            }
            try {
                return action.execute();
            } catch (WorkerInputException | GracefulShutdownException e) {
                throw e;
            } catch (Exception e) {
                if (isInterruptFailure(e) || shutdownSignal.isShutdownRequested()) {
                    throw new GracefulShutdownException(step, null, e);
                }
                if (!isRetriable(e, retryStorageErrors, retrySqlErrors) || attempt > maxRetries) {
                    rethrow(e);
                }
                long delayMs = backoffDelayMs(attempt);
                log.println("Step " + step + " failed on attempt " + attempt + "/" + totalAttempts
                        + " (retry " + attempt + "/" + maxRetries + "): " + failureReason(e)
                        + "; retrying in " + delayMs + " ms");
                if (delayMs > 0) {
                    try {
                        sleeper.sleep(delayMs);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new GracefulShutdownException(step, null, interrupted);
                    }
                    if (shutdownSignal.isShutdownRequested()) {
                        throw new GracefulShutdownException(step, null);
                    }
                }
            }
        }
    }

    long backoffDelayMs(int retryAttempt) {
        if (baseDelayMs <= 0) {
            return 0L;
        }
        int shift = Math.min(Math.max(0, retryAttempt - 1), 30);
        long factor = 1L << shift;
        if (baseDelayMs > MAX_BACKOFF_MS / factor) {
            return MAX_BACKOFF_MS;
        }
        return Math.min(MAX_BACKOFF_MS, baseDelayMs * factor);
    }

    private static boolean isRetriable(Exception e, boolean retryStorageErrors, boolean retrySqlErrors) {
        return (retryStorageErrors && e instanceof RetryableStorageException)
                || (retrySqlErrors && e instanceof SQLException);
    }

    private static boolean isInterruptFailure(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof InterruptedException
                    || cur instanceof InterruptedIOException
                    || cur instanceof ClosedByInterruptException) {
                return true;
            }
        }
        return false;
    }

    private static String failureReason(Throwable t) {
        String message = t.getMessage();
        if (message == null || message.isBlank()) {
            return t.getClass().getSimpleName();
        }
        return t.getClass().getSimpleName() + ": " + message;
    }

    @SuppressWarnings("unchecked")
    private static <E extends Exception> void rethrow(Exception e) throws E {
        if (e instanceof RuntimeException runtime) {
            throw runtime;
        }
        throw (E) e;
    }
}
