
# Custom Java Thread Pool

A lightweight, fixed-size thread pool implemented from scratch in Java to explore concurrency, thread synchronization, worker reuse, backpressure, and executor lifecycle management.

The implementation uses core Java concurrency primitives rather than relying on built-in executor or blocking queue implementations.

## Problem Statement

Creating a new thread for every incoming task can introduce significant resource overhead, uncontrolled concurrency, and inefficient thread utilization.

Design and implement a reusable, fixed-size thread pool that manages concurrent task execution while controlling resource consumption through a bounded task queue.

The implementation must support multiple concurrent task submissions, coordinate reusable worker threads, provide backpressure when the task queue reaches capacity, isolate individual task failures, and support controlled shutdown.

The objective is to explore the fundamental engineering principles behind thread pool executors by implementing their core mechanisms using Java's intrinsic synchronization primitives.

## Functional Requirements

- Create a fixed number of reusable worker threads.
- Accept executable tasks through a common submission interface.
- Store pending tasks in a thread-safe, bounded FIFO queue.
- Support multiple concurrent producers and consumers.
- Block producers when the task queue reaches capacity.
- Block idle workers when no tasks are available.
- Handle spurious thread wakeups.
- Isolate runtime exceptions thrown by individual tasks.
- Reject new task submissions after shutdown.
- Support graceful shutdown by allowing queued tasks to drain.
- Support immediate shutdown through cooperative thread interruption.
- Return pending queued tasks during immediate shutdown.

## Architecture

The implementation consists of three core components and a standalone demonstration application.

### BoundedBlockingQueue<T>

A generic, thread-safe, bounded FIFO queue responsible for:

- Task storage and capacity enforcement.
- Producer-consumer synchronization.
- Blocking insertion and retrieval.
- Graceful and immediate queue closure.
- Notification of waiting threads during state changes.
- Atomic removal and recovery of pending elements.

### WorkerTask

A reusable worker responsible for:

- Retrieving tasks from the shared queue.
- Executing submitted Runnable tasks.
- Isolating and logging runtime exceptions.
- Responding to thread interruption.
- Terminating when the queue is closed and drained.

### CustomThreadPool

The public entry point responsible for:

- Creating and starting worker threads.
- Managing the shared bounded blocking queue.
- Accepting task submissions.
- Providing blocking backpressure.
- Coordinating graceful and immediate shutdown.

### DemoApplication

A standalone application demonstrating the core functionality of the thread pool through simulated workloads and console output.

## High-Level Design

```mermaid
flowchart TD
    Client[Client Application]
    Pool[CustomThreadPool]
    Queue[BoundedBlockingQueue]
    W1[Worker Thread 1]
    W2[Worker Thread 2]
    W3[Worker Thread N]

    Client -->|submit Runnable| Pool
    Pool -->|put| Queue
    Queue -->|take| W1
    Queue -->|take| W2
    Queue -->|take| W3
```

## Task Execution Flow

1. A client submits a Runnable task to the thread pool.
2. The thread pool attempts to insert the task into the bounded blocking queue.
3. If the queue is full, the submitting thread waits until capacity becomes available or the queue is closed.
4. An available worker retrieves a task from the queue.
5. The worker executes the task outside the queue's synchronized operations.
6. Upon completion, the worker retrieves the next available task.
7. If no tasks are available and the queue remains open, the worker waits.

This approach enables worker reuse while limiting the number of concurrent worker threads and queued tasks.

## Key Design Decisions

| Area | Selected Approach |
| --- | --- |
| Thread Management | Fixed-size reusable worker pool |
| Task Abstraction | Runnable |
| Queue Abstraction | Generic bounded blocking queue |
| Internal Queue | LinkedList |
| Synchronization | Intrinsic monitor synchronization |
| Thread Coordination | wait() and notifyAll() |
| Backpressure | Blocking task submission |
| Failure Isolation | Runtime exception handling |
| Submission Rejection | IllegalStateException |
| Graceful Shutdown | Queue closure and draining |
| Immediate Shutdown | Pending task removal and worker interruption |
| Logging | java.util.logging |

### Intrinsic Monitor Synchronization

The queue uses synchronized methods to protect shared mutable state, including its contents and closure status.

Using a single intrinsic monitor ensures mutual exclusion and memory visibility across producers and consumers.

### Thread Coordination

The implementation uses wait() and notifyAll() to coordinate producers and consumers without busy waiting.

Waiting conditions are evaluated inside while loops to handle spurious wakeups and concurrent state changes.

Since producers and consumers share the same monitor wait set but wait for different conditions, notifyAll() allows waiting threads to re-evaluate their respective conditions.

### Blocking Backpressure

The bounded queue prevents an unlimited accumulation of pending tasks.

When the queue reaches capacity, submitting threads block until space becomes available, the queue is closed, or the submitting thread is interrupted.

This provides a natural backpressure mechanism.

### Task Failure Isolation

Runtime exceptions thrown by individual tasks are caught and logged by the worker.

This prevents ordinary task execution failures from directly terminating the worker and allows subsequent tasks to continue processing.

## Queue Lifecycle

The queue supports three logical states.

| State | Producer Behavior | Consumer Behavior |
| --- | --- | --- |
| Open | Accept or wait for capacity | Retrieve or wait for elements |
| Closed and Non-Empty | Reject | Consume remaining elements |
| Closed and Empty | Reject | Return null |

```mermaid
stateDiagram-v2
    [*] --> Open
    Open --> ClosedDraining: Graceful closure with pending elements
    Open --> ClosedEmpty: Graceful closure of empty queue
    Open --> ClosedEmpty: Immediate closure
    ClosedDraining --> ClosedEmpty: Remaining elements consumed
    ClosedDraining --> ClosedEmpty: Immediate closure
    ClosedEmpty --> [*]
```

All queue state transitions are protected by the same intrinsic monitor used for insertion and retrieval.

Once closed, the queue cannot be reopened.

## Usage Example

```java
public class Example {

    public static void main(String[] args)
            throws InterruptedException {

        CustomThreadPool pool = new CustomThreadPool(5, 3);

        try {
            for (int i = 1; i <= 10; i++) {
                final int taskId = i;

                pool.submit(() -> {
                    System.out.println(
                            "Executing task " + taskId
                            + " on "
                            + Thread.currentThread().getName()
                    );
                });
            }
        } finally {
            pool.shutdown();
        }
    }
}
```

This example creates three reusable worker threads with a task queue capacity of five.

When the queue is full, the submitting thread waits until a worker retrieves an existing task or the queue is closed.

## Shutdown Mechanisms

### Graceful Shutdown

```java
pool.shutdown();
```

Graceful shutdown:

- Rejects new task submissions.
- Notifies blocked producers and consumers.
- Retains previously accepted queued tasks.
- Allows workers to drain the queue.
- Does not interrupt running tasks.
- Allows workers to terminate once the queue is closed and empty.
- Does not wait for worker termination.

### Immediate Shutdown

```java
List<Runnable> pendingTasks = pool.shutdownNow();
```

Immediate shutdown:

- Rejects new task submissions.
- Atomically removes remaining queued tasks.
- Returns removed tasks to the caller.
- Notifies blocked producers and consumers.
- Requests interruption of all worker threads.
- Does not wait for worker termination.

Immediate shutdown is a best-effort operation because Java thread interruption is cooperative.

Tasks that ignore interruption may continue executing. Tasks already retrieved by workers are not included in the returned list and may still begin or continue execution.

### Shutdown Comparison

| Behavior | shutdown() | shutdownNow() |
| --- | --- | --- |
| Reject New Submissions | Yes | Yes |
| Notify Waiting Producers | Yes | Yes |
| Retain Queued Tasks | Yes | No |
| Return Pending Tasks | No | Yes |
| Interrupt Workers | No | Yes |
| Wait for Termination | No | No |

## Running the Demonstration

The project includes a standalone DemoApplication that showcases the core functionality of the custom thread pool.

### Demonstration Scenarios

| Scenario | Description |
| --- | --- |
| Concurrent Execution | Executes multiple tasks using reusable worker threads. |
| Blocking Backpressure | Demonstrates how task submissions block when the queue reaches capacity. |
| Task Failure Isolation | Demonstrates continued worker execution after a task throws a runtime exception. |
| Graceful Shutdown | Allows previously accepted tasks to complete before workers terminate. |
| Immediate Shutdown | Requests worker interruption and returns pending queued tasks. |
| Submission Rejection | Demonstrates rejection of new tasks after shutdown. |

### Running from IntelliJ IDEA

Open DemoApplication.java and run its main() method.

### Running from the Command Line

Compile the project:

```bash
mvn clean compile
```

Run the demonstration:

```bash
java -cp target/classes DemoApplication
```

If the classes are organized within a Java package, use the fully qualified class name when running the application.

### Sample Console Output

The following is an illustrative example of the output produced during concurrent task execution:

```text
========================================
Concurrent Task Execution
========================================
[custom-pool-worker-1] Started task 1
[custom-pool-worker-2] Started task 2
[custom-pool-worker-3] Started task 3
[custom-pool-worker-1] Completed task 1
[custom-pool-worker-1] Started task 4
[custom-pool-worker-2] Completed task 2
[custom-pool-worker-2] Started task 5
```

Console output includes:

- Worker thread names.
- Task execution start and completion events.
- Task submission wait times.
- Runtime exception logging.
- Thread interruption events.
- Shutdown events.
- Pending task recovery.
- Rejected task submissions.

An intentional runtime exception is logged during the failure isolation demonstration.

The demonstration uses simulated workloads and sleep intervals to illustrate concurrent behavior. Execution order, timing, and the number of recovered pending tasks may vary between runs.

## Concurrency Concepts Demonstrated

- Multithreading
- Thread pooling and worker reuse
- Producer-consumer pattern
- Intrinsic monitor synchronization
- Mutual exclusion
- Java memory visibility
- Inter-thread communication
- Spurious wakeup handling
- Bounded resource management
- Blocking backpressure
- Cooperative thread interruption
- Runtime exception isolation
- Atomic queue state transitions
- Thread pool lifecycle management
- Graceful and immediate shutdown

## Known Limitations

This project is an educational implementation focused on the fundamental mechanisms of a thread pool executor.

It is not intended to replace Java's production-ready ExecutorService or ThreadPoolExecutor implementations.

Current limitations include:

- Fixed worker count with no dynamic resizing.
- No automatic replacement of terminated workers.
- No fairness guarantees among waiting threads.
- No guarantee of task execution or completion order across multiple workers.
- No Callable or Future support.
- No individual task cancellation mechanism.
- No configurable task rejection policies.
- No termination waiting mechanism.
- No task execution metrics.
- Immediate shutdown relies on cooperative interruption.
- Tasks that interrupt their own worker threads may reduce the effective pool size.
- Nested task submissions may cause thread starvation deadlocks when the queue is full.

## Validation Status

The core implementation has undergone static code review.

A standalone demonstration application is provided to illustrate the implemented functionality.

The demonstration is not a substitute for automated unit testing or concurrency verification.

Automated unit tests, concurrency stress tests, and performance benchmarks are not included in the current version.

## Potential Future Enhancements

The current implementation intentionally focuses on core thread pool functionality. Potential extensions include:

- Callable and Future support.
- Configurable saturation and rejection policies.
- Worker failure recovery.
- Individual task cancellation.
- Executor termination tracking.
- Execution metrics and observability.
- ReentrantLock and Condition-based synchronization.
- Automated unit and concurrency testing.
- Performance benchmarking against ThreadPoolExecutor.

## Technologies

- Java
- Maven
- Core Java concurrency primitives
- Java Util Logging

## Author

Amit Bugde

[GitHub](https://github.com/amitb2255)
