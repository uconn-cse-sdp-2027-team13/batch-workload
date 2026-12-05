import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Coordinates graceful shutdown across the worker loop and retry backoff waits.
 * Either an explicit shutdown request (such as SIGTERM) or thread interruption ends work cleanly
 * after the active batch transaction commits.
 */
final class ShutdownSignal {

    private final CountDownLatch signalLatch = new CountDownLatch(1);
    private final AtomicReference<Runnable> inputCancellation = new AtomicReference<>();

    void requestShutdown() {
        signalLatch.countDown();
        cancelInput();
    }

    void registerInputCancellation(Runnable cancel) {
        inputCancellation.set(cancel);
        if (signalLatch.getCount() == 0) {
            cancelInput();
        }
    }

    void clearInputCancellation(Runnable cancel) {
        inputCancellation.compareAndSet(cancel, null);
    }

    private void cancelInput() {
        Runnable cancel = inputCancellation.getAndSet(null);
        if (cancel != null) {
            // Keep the shutdown hook free to enforce its deadline even if closing the input blocks.
            Thread cancellation = new Thread(cancel, "worker-input-cancellation");
            cancellation.setDaemon(true);
            cancellation.start();
        }
    }

    boolean isShutdownRequested() {
        return signalLatch.getCount() == 0 || Thread.currentThread().isInterrupted();
    }

    boolean isShutdownRequested(Throwable failure) {
        if (isShutdownRequested()) {
            return true;
        }
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            // Timeout exceptions can extend InterruptedIOException without interrupting the worker.
            if (cause instanceof InterruptedException || cause instanceof ClosedByInterruptException
                    || cause.getClass() == InterruptedIOException.class) {
                return true;
            }
        }
        return false;
    }

    /** Waits up to {@code millis}, waking early if shutdown is requested. */
    boolean awaitDelay(long millis) throws InterruptedException {
        if (millis <= 0) {
            return isShutdownRequested();
        }
        return signalLatch.await(millis, TimeUnit.MILLISECONDS) || isShutdownRequested();
    }
}
