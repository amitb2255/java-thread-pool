
import java.util.ArrayList;
import java.util.List;

/**
 * A fixed-size thread pool that executes submitted tasks using
 * reusable worker threads and a shared bounded blocking queue.
 *
 * <p>Worker threads are created and started during construction
 * and are reused to execute multiple submitted tasks.
 *
 * <p>When the task queue reaches its capacity, subsequent task
 * submissions block until space becomes available, providing
 * backpressure to submitting threads.
 *
 * <p>The thread pool supports two shutdown mechanisms:
 * <ul>
 *     <li>Graceful shutdown, which rejects new submissions
 *         while allowing previously accepted tasks to complete.</li>
 *     <li>Immediate shutdown, which removes pending tasks
 *         and requests interruption of worker threads.</li>
 * </ul>
 *
 * <p>Neither shutdown mechanism waits for worker termination.
 * Immediate shutdown is a best-effort operation because
 * task interruption is cooperative.
 *
 * <p>The pool does not currently replace terminated workers
 * or guarantee fairness among submitting threads.
 */
public class CustomThreadPool {

    private final BoundedBlockingQueue<Runnable> queue;

    private final List<Thread> workerThreads;

    /**
     * Constructs a thread pool with the specified queue capacity
     * and number of worker threads.
     *
     * <p>All worker threads are created and started during
     * construction and share the same task queue.
     *
     * @param capacity the maximum number of tasks that can be queued
     * @param numThreads the number of worker threads to create
     * @throws IllegalArgumentException if either capacity or
     *                                  numThreads is less than or equal to zero
     */
    public CustomThreadPool(int capacity, int numThreads) {
        if (numThreads <= 0) {
            throw new IllegalArgumentException(
                    "Number of threads must be greater than zero");
        }

        this.queue = new BoundedBlockingQueue<>(capacity);
        this.workerThreads = new ArrayList<>(numThreads);

        for (int i = 0; i < numThreads; i++) {
            Thread worker = new Thread(
                    new WorkerTask(queue),
                    "custom-pool-worker-" + (i + 1)
            );

            workerThreads.add(worker);
            worker.start();
        }
    }

    /**
     * Submits a task for execution by a worker thread.
     *
     * <p>If the task queue is full, the calling thread waits
     * until space becomes available, shutdown is initiated,
     * or the thread is interrupted.
     *
     * <p>This method returns after the task has been accepted
     * into the queue and does not wait for task completion.
     *
     * <p>New submissions are rejected once either shutdown
     * mechanism has closed the underlying task queue.
     *
     * @param task the non-null task to execute
     * @throws NullPointerException if the submitted task is null
     * @throws IllegalStateException if the thread pool's task
     *                               queue is closed
     * @throws InterruptedException if the calling thread is
     *                              interrupted while waiting
     *                              for available queue capacity
     */
    public void submit(Runnable task) throws InterruptedException {
        queue.put(task);
    }

    /**
     * Initiates a graceful shutdown of the thread pool.
     *
     * <p>New task submissions are rejected, while previously
     * accepted tasks remain available for execution.
     *
     * <p>Worker threads are not interrupted by this operation.
     * They continue processing queued tasks and terminate
     * when the task queue is closed and empty.
     *
     * <p>This method does not wait for queued tasks to complete
     * or for worker threads to terminate.
     *
     * <p>Repeated calls to this method are safe and do not
     * discard pending tasks.
     */
    public void shutdown() {
        queue.closeQueue();
    }

    /**
     * Initiates an immediate, best-effort shutdown of the
     * thread pool.
     *
     * <p>The underlying task queue is closed and all remaining
     * queued tasks are removed. Interruption is then requested
     * for every worker thread.
     *
     * <p>New task submissions are rejected.
     *
     * <p>Tasks that have already been retrieved by workers
     * are not included in the returned list and may still
     * begin or continue execution.
     *
     * <p>There is no guarantee that actively executing tasks
     * will terminate, as interruption requires cooperation
     * from the executing task.
     *
     * <p>This method does not wait for worker threads to terminate.
     * It may also be invoked after a graceful shutdown to remove
     * remaining queued tasks and interrupt workers.
     *
     * @return a list of pending tasks removed from the queue,
     *         or an empty list if no queued tasks remain
     */
    public List<Runnable> shutdownNow() {
        List<Runnable> pendingTasks = queue.closeNow();

        for (Thread thread : workerThreads) {
            thread.interrupt();
        }

        return pendingTasks;
    }
}
