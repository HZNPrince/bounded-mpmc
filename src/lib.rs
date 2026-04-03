pub mod queue;
pub use queue::{MpmcQueue, QueueInner};

use std::sync::{Condvar, Mutex};

/// A bounded, thread-safe queue that supports multiple producers and consumers.
pub trait BoundedQueue<T: Send>: Send + Sync {
    fn new(capacity: usize) -> Self
    where
        Self: Sized;

    /// Blocks if the queue is full.
    fn push(&self, item: T);

    /// Blocks if the queue is empty.
    fn pop(&self) -> T;

    /// Returns Err(item) if full.
    fn try_push(&self, item: T) -> Result<(), T>;

    /// Returns None if empty.
    fn try_pop(&self) -> Option<T>;
}

impl<T: Send> BoundedQueue<T> for MpmcQueue<T> {
    fn new(capacity: usize) -> Self
    where
        Self: Sized,
    {
        Self {
            queue: Mutex::new(QueueInner {
                buffer: (0..capacity).map(|_| None).collect(),
                head: 0,
                tail: 0,
                count: 0,
                capacity,
            }),
            not_full: Condvar::new(),
            not_empty: Condvar::new(),
        }
    }

    fn try_push(&self, item: T) -> Result<(), T> {
        let mut inner = self.queue.lock().unwrap();
        
        // Prevent blocking by returning the item if the queue is already full
        if inner.count == inner.capacity {
            return Err(item);
        }

        // Insert the item at the tail index and advance the tail, wrapping around if necessary
        let tail = inner.tail;
        inner.buffer[tail] = Some(item);
        inner.tail = (inner.tail + 1) % inner.capacity;
        inner.count += 1;

        // Drop the lock before notifying to minimize contention for the woken consumer
        drop(inner);
        
        // Wake up a sleeping consumer, if any, to let them know data is available
        self.not_empty.notify_one();

        Ok(())
    }

    fn try_pop(&self) -> Option<T> {
        let mut inner = self.queue.lock().unwrap();
        
        // Prevent blocking by returning None if the queue is empty
        if inner.count == 0 {
            return None;
        }

        // Remove the item from the head index and advance the head, wrapping around if necessary
        let head = inner.head;
        let item = inner.buffer[head].take();
        inner.head = (inner.head + 1) % inner.capacity;
        inner.count -= 1;

        // Drop the lock before notifying to minimize contention for the woken producer
        drop(inner);
        
        // Wake up a sleeping producer, if any, to let them know space is available
        self.not_full.notify_one();

        item
    }

    fn push(&self, item: T) {
        let mut inner = self.queue.lock().unwrap();

        // Suspend the current thread while the queue is full. 
        // The while loop is necessary to handle spurious wakeups and ensure space actually exists.
        while inner.count == inner.capacity {
            inner = self.not_full.wait(inner).unwrap();
        }

        // Insert the item at the tail index and advance the tail
        let tail = inner.tail;
        inner.buffer[tail] = Some(item);
        inner.tail = (inner.tail + 1) % inner.capacity;
        inner.count += 1;

        // Drop the lock before notifying
        drop(inner);
        
        // Signal a consumer that data is now available
        self.not_empty.notify_one();
    }

    fn pop(&self) -> T {
        let mut inner = self.queue.lock().unwrap();

        // Suspend the current thread while the queue is empty.
        // The while loop protects against spurious wakeups and ensures data is actually present.
        while inner.count == 0 {
            inner = self.not_empty.wait(inner).unwrap();
        }

        // Take the item from the head index and advance the head
        let head = inner.head;
        let item = inner.buffer[head].take().unwrap();
        inner.head = (inner.head + 1) % inner.capacity;
        inner.count -= 1;

        // Drop the lock before notifying
        drop(inner);
        
        // Signal a producer that space is now available
        self.not_full.notify_one();

        item
    }
}
