
import java.util.*;

/**
 * A thread-safe, bounded FIFO queue that blocks producers
 * when full and consumers when empty.
 *
 * <p>The queue supports concurrent access by multiple producers
 * and consumers using intrinsic monitor synchronization.
 * Null elements are not permitted.
 *
 * <p>The queue supports two closure mechanisms:
 * <ul>
 *     <li>Graceful closure, which rejects new insertions while
 *         allowing existing elements to be consumed.</li>
 *     <li>Immediate closure, which rejects new insertions and
 *         removes and returns all remaining queued elements.</li>
 * </ul>
 *
 * <p>Both closure mechanisms notify waiting producers and
 * consumers so they can re-evaluate the queue's state.
 * Once closed, the queue cannot be reopened.
 *
 * <p>FIFO ordering is guaranteed for stored elements, but fairness
 * among waiting producers and consumers is not guaranteed.
 *
 * @param <T> the type of elements stored in the queue
 */
public class BoundedBlockingQueue<T> {

    private final Queue<T> queue;

    private final int capacity;

    private boolean closed = false;

    /**
     * Constructs an empty, open bounded blocking queue with
     * the specified maximum capacity.
     *
     * @param maxSize the maximum number of elements the queue can hold
     * @throws IllegalArgumentException if the specified capacity
     *                                  is less than or equal to zero
     */
    public BoundedBlockingQueue(int maxSize) {
        if (maxSize <= 0) throw new IllegalArgumentException(
                "Invalid Max Size - should be greater than 0");
        this.capacity = maxSize;
        this.queue = new LinkedList<>();
    }

    /**
     * Returns the current number of elements in the queue,
     * regardless of whether the queue is open or closed.
     *
     * <p>The returned value represents a snapshot of the queue size
     * while holding the queue's monitor and may change immediately
     * afterward due to concurrent insertions or removals.
     *
     * @return the current number of elements in the queue
     */
    public synchronized int size() {
        return queue.size();
    }

    /**
     * Inserts the specified element at the tail of the queue,
     * waiting if necessary until space becomes available.
     *
     * <p>If the queue is full, the calling thread waits until
     * capacity becomes available, the queue is closed, or the
     * thread is interrupted.
     *
     * <p>If the queue is already closed or becomes closed while
     * the calling thread is waiting, the insertion is rejected.
     *
     * @param item the non-null element to insert into the queue
     * @throws NullPointerException if the specified element is null
     * @throws IllegalStateException if the queue is closed
     * @throws InterruptedException if the calling thread is
     *                              interrupted while waiting
     *                              for available capacity
     */
    public synchronized void put(T item) throws InterruptedException {
        Objects.requireNonNull(item, "Queue item cannot be null");

        while (!closed && queue.size() == capacity) {
            wait();
        }

        if (closed) {
            throw new IllegalStateException("Queue is closed");
        }

        queue.offer(item);
        notifyAll();
    }

    /**
     * Retrieves and removes the element at the head of the queue,
     * waiting if necessary until an element becomes available.
     *
     * <p>If the queue is open and empty, the calling thread waits
     * until an element becomes available, the queue is closed,
     * or the thread is interrupted.
     *
     * <p>If the queue is closed but still contains elements,
     * those elements remain available for consumption in
     * first-in, first-out (FIFO) order.
     *
     * <p>If the queue is closed and empty, this method returns
     * null immediately, indicating that no further elements
     * will become available.
     *
     * @return the element removed from the head of the queue,
     *         or null if the queue is closed and empty
     * @throws InterruptedException if the calling thread is
     *                              interrupted while waiting
     *                              for an available element
     */
    public synchronized T take() throws InterruptedException {
        while (!closed && queue.isEmpty()) {
            wait();
        }

        if (closed && queue.isEmpty()) {
            return null;
        }

        T item = queue.poll();
        notifyAll();
        return item;
    }

    /**
     * Permanently closes the queue to further insertions while
     * allowing previously inserted elements to be consumed.
     *
     * <p>All waiting producers and consumers are notified so
     * that they can re-evaluate the queue's state. Producers
     * observing the closed state reject their pending insertions,
     * while consumers may continue draining existing elements.
     *
     * <p>Once the queue is closed and empty, subsequent calls
     * to {@link #take()} return null.
     *
     * <p>This operation is idempotent. Repeated calls do not
     * change the queue's closed state or discard its contents.
     *
     * <p>This method does not wait for the queue to be drained
     * or for consumers to finish processing retrieved elements.
     */
    public synchronized void closeQueue() {
        this.closed = true;
        notifyAll();
    }

    /**
     * Permanently closes the queue and removes all remaining
     * queued elements.
     *
     * <p>The queue is closed, its remaining elements are copied,
     * and its contents are cleared atomically under the queue's
     * intrinsic monitor.
     *
     * <p>All waiting producers and consumers are notified.
     * Subsequent insertions are rejected, and subsequent calls
     * to {@link #take()} return null.
     *
     * <p>This method may also be invoked after graceful closure
     * to remove any elements that have not yet been consumed.
     *
     * <p>This operation does not interrupt consumers or affect
     * elements that have already been retrieved from the queue.
     *
     * @return a separate list containing the removed elements
     *         in FIFO order, or an empty list if no elements remain
     */
    public synchronized List<T> closeNow() {
        closed = true;

        List<T> pendingTasks = new ArrayList<>(queue);
        queue.clear();

        notifyAll();

        return pendingTasks;
    }
}
