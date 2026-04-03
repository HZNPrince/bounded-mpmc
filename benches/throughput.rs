use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use mpmc::{BoundedQueue, MpmcQueue};

fn bench_mpmc(
    num_producers: usize,
    num_consumers: usize,
    items_per_producer: usize,
    capacity: usize,
) {
    let queue = Arc::new(MpmcQueue::new(capacity));
    let total_items = num_producers * items_per_producer;
    let items_per_consumer = total_items / num_consumers;

    thread::scope(|s| {
        for _ in 0..num_producers {
            let q = Arc::clone(&queue);
            s.spawn(move || {
                for val in 0..items_per_producer {
                    q.push(black_box(val));
                }
            });
        }

        for _ in 0..num_consumers {
            let q = Arc::clone(&queue);
            s.spawn(move || {
                for _ in 0..items_per_consumer {
                    black_box(q.pop());
                }
            });
        }
    });
}

fn symmetric_benchmarks(c: &mut Criterion) {
    let mut group = c.benchmark_group("symmetric");
    group.sample_size(35);
    group.measurement_time(Duration::from_secs(8));

    for &threads in &[1, 2, 4, 8, 16] {
        for &cap in &[64, 256, 1024] {
            group.bench_function(&format!("{threads}p_{threads}c_cap{cap}"), |b| {
                b.iter(|| bench_mpmc(threads, threads, 1_000, cap))
            });
        }
    }

    group.finish();
}

fn asymmetric_benchmarks(c: &mut Criterion) {
    let mut group = c.benchmark_group("asymmetric");
    group.sample_size(20);
    group.measurement_time(Duration::from_secs(8));

    group.bench_function("8p_2c_cap256", |b| b.iter(|| bench_mpmc(8, 2, 1_000, 256)));

    group.bench_function("2p_8c_cap256", |b| b.iter(|| bench_mpmc(2, 8, 1_000, 256)));

    group.finish();
}

criterion_group!(benches, symmetric_benchmarks, asymmetric_benchmarks);
criterion_main!(benches);
