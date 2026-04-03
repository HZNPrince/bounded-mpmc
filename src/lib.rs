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
        if inner.count == inner.capacity {
            return Err(item);
        }

        let tail = inner.tail;
        inner.buffer[tail] = Some(item);
        inner.tail = (inner.tail + 1) % inner.capacity;
        inner.count += 1;

        // Release lock before notifying to reduce contention
        drop(inner);
        self.not_empty.notify_one();

        Ok(())
    }

    fn try_pop(&self) -> Option<T> {
        let mut inner = self.queue.lock().unwrap();
        if inner.count == 0 {
            return None;
        }

        let head = inner.head;
        let item = inner.buffer[head].take();
        inner.head = (inner.head + 1) % inner.capacity;
        inner.count -= 1;

        drop(inner);
        self.not_full.notify_one();

        item
    }

    fn push(&self, item: T) {
        let mut inner = self.queue.lock().unwrap();

        // Wait until space is available (while loop guards against spurious wakeups)
        while inner.count == inner.capacity {
            inner = self.not_full.wait(inner).unwrap();
        }

        let tail = inner.tail;
        inner.buffer[tail] = Some(item);
        inner.tail = (inner.tail + 1) % inner.capacity;
        inner.count += 1;

        drop(inner);
        self.not_empty.notify_one();
    }

    fn pop(&self) -> T {
        let mut inner = self.queue.lock().unwrap();

        // Wait until data is available (while loop guards against spurious wakeups)
        while inner.count == 0 {
            inner = self.not_empty.wait(inner).unwrap();
        }

        let head = inner.head;
        let item = inner.buffer[head].take().unwrap();
        inner.head = (inner.head + 1) % inner.capacity;
        inner.count -= 1;

        drop(inner);
        self.not_full.notify_one();

        item
    }
}
