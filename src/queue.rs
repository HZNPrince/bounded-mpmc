use std::sync::{Condvar, Mutex};

pub struct MpmcQueue<T> {
    pub queue: Mutex<QueueInner<T>>,
    pub not_full: Condvar,  // Signaled when there is space
    pub not_empty: Condvar, // Signaled when slots are full
}

pub struct QueueInner<T> {
    pub buffer: Vec<Option<T>>, // Fixed-size ring buffer
    pub head: usize,            // Index to pop from
    pub tail: usize,            // Index to push to
    pub count: usize,           // Current number of items
    pub capacity: usize,        // Max slots limit
}
