
import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * A reusable worker that continuously retrieves and executes
 * tasks from a shared bounded blocking queue.
 *
 * <p>The worker blocks when no tasks are available and the
 * queue remains open.
 *
 * <p>The worker terminates when its thread is interrupted
 * or when the queue is closed and contains no remaining tasks.
 *
 * <p>Runtime exceptions thrown by individual tasks are logged
 * without directly terminating the worker, allowing subsequent
 * tasks to be processed.
 *
 * <p>Interruption is cooperative. Tasks that ignore interruption
 * may continue executing after interruption has been requested.
 */
public class WorkerTask implements Runnable {

    private static final Logger LOGGER =
            Logger.getLogger(WorkerTask.class.getName());

    private final BoundedBlockingQueue<Runnable> queue;

    /**
     * Constructs a worker that retrieves tasks from the
     * specified shared queue.
     *
     * @param queue the queue from which tasks are retrieved
     * @throws NullPointerException if the queue is null
     */
    public WorkerTask(BoundedBlockingQueue<Runnable> queue) {
        this.queue = Objects.requireNonNull(
                queue, "Queue cannot be null");
    }

    /**
     * Continuously retrieves and executes tasks from the shared
     * queue until the worker's thread is interrupted or the
     * queue is closed and empty.
     *
     * <p>A null value returned by the queue indicates that no
     * further tasks are available and causes the worker to terminate.
     *
     * <p>If interrupted while waiting for a task, the worker
     * restores the interrupted status and exits the execution loop.
     *
     * <p>Runtime exceptions thrown during task execution are
     * logged with the worker thread's name and exception details.
     * Such exceptions do not directly terminate the worker.
     *
     * <p>Errors and unexpected failures outside task execution
     * are not handled by this method and may terminate the worker.
     */
    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {

            Runnable task;

            try {
                task = queue.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }

            if (task == null) {
                break;
            }

            try {
                task.run();
            } catch (RuntimeException e) {
                LOGGER.log(Level.SEVERE,
                        "Task execution failed in worker: " + Thread.currentThread().getName(), e);
            }
        }
    }
}
