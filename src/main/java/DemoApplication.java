
import java.util.List;

/**
 * Demonstrates concurrent task execution, blocking backpressure,
 * task failure isolation, and thread pool shutdown mechanisms.
 */
public class DemoApplication {

    public static void main(String[] args) throws InterruptedException {

        demonstrateTaskExecution();
        demonstrateBackpressure();
        demonstrateFailureIsolation();
        demonstrateGracefulShutdown();
        demonstrateImmediateShutdown();
        demonstrateSubmissionRejection();
    }

    /**
     * Demonstrates concurrent task execution and worker reuse.
     */
    private static void demonstrateTaskExecution()
            throws InterruptedException {

        printHeader("Concurrent Task Execution");

        CustomThreadPool pool = new CustomThreadPool(5, 3);

        for (int i = 1; i <= 10; i++) {
            final int taskId = i;

            pool.submit(() -> executeTask(taskId, 500));
        }

        pool.shutdown();

        Thread.sleep(3000);
    }

    /**
     * Demonstrates blocking submissions when the queue is full.
     */
    private static void demonstrateBackpressure()
            throws InterruptedException {

        printHeader("Blocking Backpressure");

        CustomThreadPool pool = new CustomThreadPool(2, 1);

        for (int i = 1; i <= 5; i++) {
            final int taskId = i;

            System.out.println("Submitting task " + taskId);

            long start = System.currentTimeMillis();

            pool.submit(() -> executeTask(taskId, 1000));

            long elapsed = System.currentTimeMillis() - start;

            System.out.println(
                    "Task " + taskId + " accepted after "
                            + elapsed + " ms");
        }

        pool.shutdown();

        Thread.sleep(4000);
    }

    /**
     * Demonstrates that a worker continues processing tasks
     * after a task throws a runtime exception.
     */
    private static void demonstrateFailureIsolation()
            throws InterruptedException {

        printHeader("Task Failure Isolation");

        CustomThreadPool pool = new CustomThreadPool(5, 1);

        pool.submit(() -> executeTask(1, 500));

        pool.submit(() -> {
            throw new RuntimeException("Intentional task failure");
        });

        pool.submit(() -> executeTask(3, 500));

        pool.shutdown();

        Thread.sleep(2000);
    }

    /**
     * Demonstrates graceful shutdown and processing of
     * previously accepted tasks.
     */
    private static void demonstrateGracefulShutdown()
            throws InterruptedException {

        printHeader("Graceful Shutdown");

        CustomThreadPool pool = new CustomThreadPool(5, 2);

        for (int i = 1; i <= 5; i++) {
            final int taskId = i;

            pool.submit(() -> executeTask(taskId, 1000));
        }

        System.out.println("Initiating graceful shutdown");

        pool.shutdown();

        System.out.println("Graceful shutdown requested");

        Thread.sleep(4000);
    }

    /**
     * Demonstrates immediate shutdown, worker interruption,
     * and recovery of pending tasks.
     */
    private static void demonstrateImmediateShutdown()
            throws InterruptedException {

        printHeader("Immediate Shutdown");

        CustomThreadPool pool = new CustomThreadPool(10, 2);

        for (int i = 1; i <= 10; i++) {
            final int taskId = i;

            pool.submit(() -> executeTask(taskId, 3000));
        }

        Thread.sleep(500);

        System.out.println("Initiating immediate shutdown");

        List<Runnable> pendingTasks = pool.shutdownNow();

        System.out.println(
                "Pending tasks recovered: " + pendingTasks.size());

        Thread.sleep(1000);
    }

    /**
     * Demonstrates rejection of submissions after shutdown.
     */
    private static void demonstrateSubmissionRejection()
            throws InterruptedException {

        printHeader("Submission Rejection");

        CustomThreadPool pool = new CustomThreadPool(5, 2);

        pool.shutdown();

        try {
            pool.submit(() -> executeTask(1, 500));
        } catch (IllegalStateException e) {
            System.out.println(
                    "Task rejected: " + e.getMessage());
        }
    }

    /**
     * Simulates task execution and logs worker activity.
     */
    private static void executeTask(int taskId, long duration) {

        String worker = Thread.currentThread().getName();

        System.out.printf(
                "[%s] Started task %d%n", worker, taskId);

        try {
            Thread.sleep(duration);

            System.out.printf(
                    "[%s] Completed task %d%n", worker, taskId);

        } catch (InterruptedException e) {
            System.out.printf(
                    "[%s] Interrupted task %d%n", worker, taskId);

            Thread.currentThread().interrupt();
        }
    }

    private static void printHeader(String title) {
        System.out.println();
        System.out.println("========================================");
        System.out.println(title);
        System.out.println("========================================");
    }
}
