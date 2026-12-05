import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Coordinates graceful shutdown across the worker loop and retry backoff waits.
 * Either an explicit shutdown request (such as SIGTERM) or thread interruption ends work cleanly
 * after the active batch transaction commits.
 */
final class ShutdownSignal {

    private final AtomicBoolean requested = new AtomicBoolean(false);
    private final CountDownLatch signalLatch = new CountDownLatch(1);

    void requestShutdown() {
        requested.set(true);
        signalLatch.countDown();
    }

    boolean isShutdownRequested() {
        return requested.get() || Thread.currentThread().isInterrupted();
    }

    boolean wasRequestedViaHook() {
        return requested.get();
    }

    /** Waits up to {@code millis}, waking early if shutdown is requested. */
    boolean awaitDelay(long millis) throws InterruptedException {
        if (millis <= 0) {
            return isShutdownRequested();
        }
        return signalLatch.await(millis, TimeUnit.MILLISECONDS) || isShutdownRequested();
    }
}
