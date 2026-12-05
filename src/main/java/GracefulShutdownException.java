/**
 * Thrown after an interrupted run finishes committing its active batch and checkpoint.
 * {@link Main} turns this into exit code 10 so the orchestrator can resume on another attempt.
 */
final class GracefulShutdownException extends RuntimeException {

    private final WorkerStep step;
    private final LoadProgress progress;

    GracefulShutdownException(WorkerStep step, LoadProgress progress) {
        this(step, progress, null);
    }

    GracefulShutdownException(WorkerStep step, LoadProgress progress, Throwable cause) {
        super("Graceful shutdown requested during " + step, cause);
        this.step = step;
        this.progress = progress;
    }

    WorkerStep step() {
        return step;
    }

    LoadProgress progress() {
        return progress;
    }
}
