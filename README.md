# Bounded MPMC Queue

A fast, thread-safe, and bounded multi-producer multi-consumer (MPMC) queue in Rust. This project was built utilizing only the standard library (`std`), with no external dependencies for the core implementation, adhering to zero `unsafe` code.

## Architecture

At the heart of the queue is a **Mutex-protected Ring Buffer**:
- **Fixed-size capacity:** The buffer (`Vec<Option<T>>`) is pre-allocated upon creation, entirely avoiding runtime memory allocations during `push` and `pop` operations.
- **Modulo Arithmetic:** Read (`head`) and write (`tail`) pointers wrap around logically, achieving fast `O(1)` performance.
- **Coordination:** Thread synchronization is achieved cleanly via `std::sync::Condvar`. 
  - Producers sleep on a `not_full` condition variable when the queue is at capacity.
  - Consumers sleep on a `not_empty` condition variable when there's no data.
- **Optimized Lock Hand-off:** Condition variables are notified *after* deliberately dropping the Mutex lock. This significantly reduces lock contention, enabling woken threads to acquire the lock immediately without waiting for the notifier to release.

## Features

- **Blocking APIs (`push`, `pop`):** Seamlessly block threads when the queue is full/empty until space/data is available.
- **Non-blocking APIs (`try_push`, `try_pop`):** Return immediately with `Result` or `Option` types without halting thread execution.
- **Zero Unsafe Code:** Relies purely on safe Rust concurrency primitives (`Mutex` and `Condvar`).
- **Heavy Contention Resiliency:** Robust against deadlocks and thundering herd scenarios (utilizing `notify_one`).

## Usage

You can use the queue by wrapping it in an `Arc` to share ownership across threads:

```rust
use mpmc::{BoundedQueue, MpmcQueue};
use std::sync::Arc;
use std::thread;

fn main() {
    let queue = Arc::new(MpmcQueue::new(64));

    // Producer Thread
    let q_clone = Arc::clone(&queue);
    thread::spawn(move || {
        q_clone.push(42);
    });

    // Consumer Thread
    let val = queue.pop();
    assert_eq!(val, 42);
}
```

## Testing

This repository includes a comprehensive concurrent test suite designed to prove correctness and safety under varying levels of contention and asymmetric workloads.

```sh
# Run the integration test suite
cargo test
```

**Key Tests Included:**
- `mpmc_sum_invariant`: The primary correctness test. It spawns `N` producers inserting incremental sequences and `M` consumers computing local sums. Validates that no items are lost or duplicated without enforcing global sequential ordering (which is impossible across multiple independent threads).
- `capacity_one_stress`: Imposes maximum possible blocking pressure.
- `stress_test_high_throughput`: Pushes 400,000+ items rapidly across multiple threads.

## Benchmarks

Throughput was measured using the `criterion` framework across varying thread configurations and capacities.

```sh
# Run criterion benchmarks
cargo bench
```

### Throughput Overview

*Note: Results were measured on an M-series Mac processor.*

| Configuration           | Capacity | Ops / Sec    | Time per op (approx.) |
|-------------------------|----------|--------------|-----------------------|
| 1 Producer / 1 Consumer | 1024     | ~11.9 million | 84 µs / 1k items      |
| 4 Producer / 4 Consumer | 1024     | ~12.8 million | 625 µs / 1k items     |
| 8 Producer / 8 Consumer | 1024     | ~11.5 million | 1.39 ms / 1k items    |
| 16 Prod / 16 Cons       | 1024     | ~9.9 million  | 3.24 ms / 1k items    |

**Analysis:**
- **Higher Capacities are faster:** Larger capacities (1024 vs 64) result in fewer instances where threads get blocked waiting for `Condvar` signals, achieving up to 2x higher throughput globally.
- **Symmetric Thread Scaling:** Peak total throughput is frequently near 4x4 or 8x8 configurations depending on buffer size, after which mutex contention overhead starts dominating.
- **Asymmetric Workloads:** Configurations with mismatched producers and consumers heavily emphasize the efficiency of `Condvar` blocking, showcasing resilient scheduling control.
