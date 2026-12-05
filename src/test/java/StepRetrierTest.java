import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class StepRetrierTest {

    @Test
    void retriesTransientErrorsWithExponentialBackoffAndLogsStepDetails() throws Exception {
        ShutdownSignal shutdown = new ShutdownSignal();
        List<Long> recordedDelays = new ArrayList<>();
        ByteArrayOutputStream logBytes = new ByteArrayOutputStream();
        StepRetrier retrier = new StepRetrier(
                3, 1000L, shutdown, recordedDelays::add, new PrintStream(logBytes, true, StandardCharsets.UTF_8));
        AtomicInteger attempts = new AtomicInteger();

        String result = retrier.run(WorkerStep.FETCH, () -> {
            int attempt = attempts.incrementAndGet();
            if (attempt < 4) {
                throw new RetryableStorageException("transient outage #" + attempt, null);
            }
            return "ok";
        });

        assertEquals("ok", result);
        assertEquals(4, attempts.get());
        assertEquals(List.of(1000L, 2000L, 4000L), recordedDelays);
        String logs = logBytes.toString(StandardCharsets.UTF_8);
        assertTrue(logs.contains("Step FETCH failed on attempt 1/4 (retry 1/3): RetryableStorageException: transient outage #1"));
        assertTrue(logs.contains("Step FETCH failed on attempt 3/4 (retry 3/3): RetryableStorageException: transient outage #3"));
    }

    @Test
    void exhaustsRetriesAndEscalatesTransientException() {
        ShutdownSignal shutdown = new ShutdownSignal();
        List<Long> recordedDelays = new ArrayList<>();
        StepRetrier retrier = new StepRetrier(
                2, 50L, shutdown, recordedDelays::add, new PrintStream(new ByteArrayOutputStream()));
        AtomicInteger attempts = new AtomicInteger();

        assertThrows(SQLException.class, () -> retrier.run(WorkerStep.VERIFY, () -> {
            attempts.incrementAndGet();
            throw new SQLException("mysql temporarily unavailable");
        }));

        assertEquals(3, attempts.get());
        assertEquals(List.of(50L, 100L), recordedDelays);
    }

    @Test
    void doesNotRetryPermanentInputOrNonRetryableIoErrors() {
        ShutdownSignal shutdown = new ShutdownSignal();
        List<Long> recordedDelays = new ArrayList<>();
        StepRetrier retrier = new StepRetrier(
                3, 100L, shutdown, recordedDelays::add, new PrintStream(new ByteArrayOutputStream()));
        AtomicInteger attempts = new AtomicInteger();

        assertThrows(WorkerInputException.class, () -> retrier.run(WorkerStep.VALIDATE, () -> {
            attempts.incrementAndGet();
            throw new WorkerInputException("bad header");
        }));
        assertEquals(1, attempts.get());

        assertThrows(IOException.class, () -> retrier.run(WorkerStep.FETCH, () -> {
            attempts.incrementAndGet();
            throw new IOException("missing local file");
        }));
        assertEquals(2, attempts.get());
        assertTrue(recordedDelays.isEmpty());
    }

    @Test
    void abortsRetryBackoffImmediatelyWhenShutdownRequested() {
        ShutdownSignal shutdown = new ShutdownSignal();
        StepRetrier retrier = new StepRetrier(
                3, 1000L, shutdown,
                delay -> shutdown.requestShutdown(),
                new PrintStream(new ByteArrayOutputStream()));

        assertThrows(GracefulShutdownException.class, () -> retrier.run(WorkerStep.LOAD, () -> {
            throw new SQLException("transient");
        }));
    }
}
