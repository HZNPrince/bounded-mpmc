use std::sync::Arc;
use std::thread;

use mpmc::{BoundedQueue, MpmcQueue};

#[test]
fn single_thread_push_pop() {
    let queue: MpmcQueue<i32> = MpmcQueue::new(5);

    for num in 0..5 {
        queue.push(num);
    }

    // Verify FIFO ordering
    for num in 0..5 {
        assert_eq!(queue.pop(), num);
    }
}

#[test]
fn try_push_full_returns_err() {
    let queue: MpmcQueue<i32> = MpmcQueue::new(5);

    for num in 0..5 {
        queue.push(num);
    }

    assert_eq!(queue.try_push(6), Err(6));
}

#[test]
fn try_pop_empty_returns_none() {
    let queue: MpmcQueue<i32> = MpmcQueue::new(5);
    assert_eq!(queue.try_pop(), None);
}

// Spawns producers and consumers, then verifies that the sum of all
// popped items matches the expected mathematical sum.
// If any item is lost or duplicated, the sums won't match.
fn run_sum_invariant(
    num_producers: usize,
    num_consumers: usize,
    items_per_producer: usize,
    capacity: usize,
) {
    let queue = Arc::new(MpmcQueue::new(capacity));
    let total_items = num_producers * items_per_producer;
    let expected_sum: u64 =
        num_producers as u64 * (items_per_producer as u64 * (items_per_producer as u64 + 1)) / 2;

    assert_eq!(
        total_items % num_consumers, 0,
        "total items must divide evenly across consumers"
    );
    let items_per_consumer = total_items / num_consumers;

    thread::scope(|s| {
        for _ in 0..num_producers {
            let q = Arc::clone(&queue);
            s.spawn(move || {
                for val in 1..=items_per_producer {
                    q.push(val as u64);
                }
            });
        }

        let consumers: Vec<_> = (0..num_consumers)
            .map(|_| {
                let q = Arc::clone(&queue);
                s.spawn(move || -> u64 {
                    let mut sum: u64 = 0;
                    for _ in 0..items_per_consumer {
                        sum += q.pop();
                    }
                    sum
                })
            })
            .collect();

        let actual_sum: u64 = consumers.into_iter().map(|h| h.join().unwrap()).sum();

        assert_eq!(
            actual_sum, expected_sum,
            "sum mismatch: {num_producers}p/{num_consumers}c, capacity={capacity}"
        );
    });
}

// Symmetric: equal number of producers and consumers
#[test]
fn sum_invariant_1p_1c() { run_sum_invariant(1, 1, 10_000, 64); }

#[test]
fn sum_invariant_2p_2c() { run_sum_invariant(2, 2, 10_000, 64); }

#[test]
fn sum_invariant_4p_4c() { run_sum_invariant(4, 4, 10_000, 64); }

#[test]
fn sum_invariant_8p_8c() { run_sum_invariant(8, 8, 10_000, 256); }

#[test]
fn sum_invariant_16p_16c() { run_sum_invariant(16, 16, 10_000, 1024); }

// Asymmetric: unequal producers and consumers
#[test]
fn sum_invariant_8p_2c() { run_sum_invariant(8, 2, 10_000, 256); }

#[test]
fn sum_invariant_2p_8c() { run_sum_invariant(2, 8, 10_000, 256); }

// Edge case: capacity 1 forces maximum blocking contention
#[test]
fn capacity_one_stress() { run_sum_invariant(4, 4, 5_000, 1); }

#[test]
fn single_item_many_threads() { run_sum_invariant(16, 16, 1, 64); }

// High volume: 400K total items
#[test]
fn stress_test_high_throughput() { run_sum_invariant(4, 4, 100_000, 256); }
