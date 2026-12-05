import java.io.BufferedReader;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Streams CSV data rows into account_payment in batches.
 * Only one batch of rows is held in memory at a time, never the whole file.
 * Each batch's inserts and its file_progress update are committed together,
 * so after a crash or graceful shutdown the checkpoint always matches the rows that were really saved.
 */
final class CsvLoader {

    @FunctionalInterface
    interface ConnectionSupplier {
        Connection get() throws SQLException;
    }

    private Connection connection;
    private final ConnectionSupplier connectionSupplier;
    private final AccountPaymentStore store;
    private final String jobId;
    private final int batchSize;
    private final ShutdownSignal shutdownSignal;
    private final StepRetrier retrier;

    CsvLoader(Connection connection, AccountPaymentStore store, String jobId, int batchSize) {
        this(connection, null, store, jobId, batchSize, new ShutdownSignal(), StepRetrier.noRetries(new ShutdownSignal()));
    }

    CsvLoader(
            Connection connection,
            AccountPaymentStore store,
            String jobId,
            int batchSize,
            ShutdownSignal shutdownSignal,
            StepRetrier retrier) {
        this(connection, null, store, jobId, batchSize, shutdownSignal, retrier);
    }

    CsvLoader(
            Connection connection,
            ConnectionSupplier connectionSupplier,
            AccountPaymentStore store,
            String jobId,
            int batchSize,
            ShutdownSignal shutdownSignal,
            StepRetrier retrier) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.connectionSupplier = connectionSupplier;
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.jobId = Objects.requireNonNull(jobId, "jobId must not be null");
        this.batchSize = batchSize;
        this.shutdownSignal = Objects.requireNonNull(shutdownSignal, "shutdownSignal must not be null");
        this.retrier = Objects.requireNonNull(retrier, "retrier must not be null");
    }

    Connection connection() {
        return connection;
    }

    /**
     * Loads every data row after the header. The caller has already read and checked the header line.
     * On a retry, rows up to the saved checkpoint are skipped and counting continues from the saved totals.
     */
    LoadProgress load(BufferedReader dataLines) throws IOException, SQLException {
        LoadProgress progress = retrier.runDatabase(WorkerStep.LOAD, () -> {
            reconnectIfNeeded();
            connection.setAutoCommit(false);
            return store.readProgress(connection, jobId);
        });
        long lineNumber = skipCommittedLines(dataLines, progress);

        List<AccountPaymentRow> batch = new ArrayList<>(batchSize);
        int linesInBatch = 0;
        while (true) {
            if (shutdownSignal.isShutdownRequested()) {
                progress = flushPendingBatch(progress, batch, linesInBatch, lineNumber);
                throw new GracefulShutdownException(WorkerStep.LOAD, progress);
            }
            String line;
            try {
                line = dataLines.readLine();
            } catch (InterruptedIOException | ClosedByInterruptException interrupted) {
                progress = flushPendingBatch(progress, batch, linesInBatch, lineNumber);
                throw new GracefulShutdownException(WorkerStep.LOAD, progress, interrupted);
            }
            if (line == null) {
                break;
            }
            lineNumber++;
            linesInBatch++;
            AccountPaymentRow row = CsvRowParser.parse(lineNumber, line);
            if (row != null) {
                batch.add(row);
            }
            if (linesInBatch == batchSize) {
                progress = commitBatch(progress, batch, linesInBatch, lineNumber);
                batch.clear();
                linesInBatch = 0;
                if (shutdownSignal.isShutdownRequested()) {
                    throw new GracefulShutdownException(WorkerStep.LOAD, progress);
                }
            }
        }
        progress = flushPendingBatch(progress, batch, linesInBatch, lineNumber);
        if (shutdownSignal.isShutdownRequested()) {
            throw new GracefulShutdownException(WorkerStep.LOAD, progress);
        }
        return progress;
    }

    /** Reads past rows an earlier attempt already committed. Returns the last skipped line number. */
    private long skipCommittedLines(BufferedReader dataLines, LoadProgress progress) throws IOException {
        long checkpoint = progress.checkpointOffset();
        long skipped = 0;
        while (skipped < checkpoint) {
            if (shutdownSignal.isShutdownRequested()) {
                throw new GracefulShutdownException(WorkerStep.LOAD, progress);
            }
            try {
                if (dataLines.readLine() == null) {
                    break;
                }
            } catch (InterruptedIOException | ClosedByInterruptException interrupted) {
                throw new GracefulShutdownException(WorkerStep.LOAD, progress, interrupted);
            }
            skipped++;
        }
        return skipped;
    }

    private LoadProgress flushPendingBatch(
            LoadProgress progress, List<AccountPaymentRow> batch, int linesInBatch, long lastLineNumber)
            throws SQLException {
        if (linesInBatch <= 0) {
            return progress;
        }
        return commitBatch(progress, batch, linesInBatch, lastLineNumber);
    }

    LoadProgress commitBatch(LoadProgress progress, List<AccountPaymentRow> rows,
                             int linesInBatch, long lastLineNumber) throws SQLException {
        int failed = linesInBatch - rows.size(); // lines that did not parse into a row
        LoadProgress updated = progress.plusBatch(linesInBatch, rows.size(), failed, lastLineNumber);
        return retrier.runCommit(WorkerStep.LOAD, () -> {
            reconnectIfNeeded();
            try {
                store.insertRows(connection, jobId, rows);
                store.saveProgress(connection, jobId, updated);
                connection.commit();
                return updated;
            } catch (SQLException e) {
                rollbackAfter(e);
                throw e;
            }
        });
    }

    private void reconnectIfNeeded() throws SQLException {
        if (connectionSupplier == null) {
            return;
        }
        boolean valid;
        try {
            valid = !connection.isClosed() && connection.isValid(2);
        } catch (SQLException e) {
            valid = false;
        }
        if (!valid) {
            try {
                connection.close();
            } catch (SQLException ignored) {
            }
            connection = connectionSupplier.get();
            connection.setAutoCommit(false);
        }
    }

    // Undo the half-finished batch so its rows and its progress update are both discarded.
    private void rollbackAfter(SQLException original) {
        try {
            connection.rollback();
        } catch (SQLException rollbackError) {
            // The database is probably unreachable; keep the first error as the main one.
            original.addSuppressed(rollbackError);
        }
    }
}
