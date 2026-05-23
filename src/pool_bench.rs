use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// ── Fake DB connection ──────────────────────────────────────────
// Simulates a real connection: creation is expensive, queries are cheap.

pub struct FakeConn {
    id: u64,
}

impl FakeConn {
    fn new(id: u64) -> Self {
        // Simulate connection handshake (~1ms)
        std::thread::sleep(Duration::from_millis(1));
        FakeConn { id }
    }

    async fn query(&self) -> u64 {
        // Simulate a fast query (~50µs)
        tokio::time::sleep(Duration::from_micros(50)).await;
        self.id
    }
}

static CONN_COUNTER: AtomicU64 = AtomicU64::new(0);

fn next_conn() -> FakeConn {
    FakeConn::new(CONN_COUNTER.fetch_add(1, Ordering::Relaxed))
}

// ── Pool strategies ─────────────────────────────────────────────

// 1. Mutex<Vec<T>> — simplest possible pool
mod mutex_pool {
    use super::*;

    pub struct Pool {
        conns: Mutex<Vec<FakeConn>>,
        max_size: usize,
    }

    impl Pool {
        pub fn new(size: usize) -> Self {
            let conns: Vec<FakeConn> = (0..size).map(|_| next_conn()).collect();
            Pool {
                conns: Mutex::new(conns),
                max_size: size,
            }
        }

        pub async fn execute(&self) -> u64 {
            let conn = loop {
                {
                    let mut pool = self.conns.lock().unwrap();
                    if let Some(c) = pool.pop() {
                        break c;
                    }
                }
                // Spin-yield when empty
                tokio::task::yield_now().await;
            };

            let result = conn.query().await;

            let mut pool = self.conns.lock().unwrap();
            if pool.len() < self.max_size {
                pool.push(conn);
            }

            result
        }
    }
}

// 2. Semaphore + Mutex — bounded async waiting (deadpool pattern)
mod semaphore_pool {
    use super::*;
    use tokio::sync::Semaphore;

    pub struct Pool {
        conns: Mutex<Vec<FakeConn>>,
        sem: Semaphore,
    }

    impl Pool {
        pub fn new(size: usize) -> Self {
            let conns: Vec<FakeConn> = (0..size).map(|_| next_conn()).collect();
            Pool {
                conns: Mutex::new(conns),
                sem: Semaphore::new(size),
            }
        }

        pub async fn execute(&self) -> u64 {
            let _permit = self.sem.acquire().await.unwrap();

            let conn = {
                let mut pool = self.conns.lock().unwrap();
                pool.pop().unwrap()
            };

            let result = conn.query().await;

            {
                let mut pool = self.conns.lock().unwrap();
                pool.push(conn);
            }

            result
        }
    }
}

// 3. Crossbeam ArrayQueue — lock-free bounded queue
mod crossbeam_pool {
    use super::*;
    use crossbeam_queue::ArrayQueue;

    pub struct Pool {
        queue: ArrayQueue<FakeConn>,
    }

    impl Pool {
        pub fn new(size: usize) -> Self {
            let queue = ArrayQueue::new(size);
            for _ in 0..size {
                queue.push(next_conn()).ok();
            }
            Pool { queue }
        }

        pub async fn execute(&self) -> u64 {
            let conn = loop {
                if let Some(c) = self.queue.pop() {
                    break c;
                }
                tokio::task::yield_now().await;
            };

            let result = conn.query().await;

            self.queue.push(conn).ok();

            result
        }
    }
}

// 4. Flume channel — MPMC channel as pool
mod flume_pool {
    use super::*;

    pub struct Pool {
        tx: flume::Sender<FakeConn>,
        rx: flume::Receiver<FakeConn>,
    }

    impl Pool {
        pub fn new(size: usize) -> Self {
            let (tx, rx) = flume::bounded(size);
            for _ in 0..size {
                tx.send(next_conn()).ok();
            }
            Pool { tx, rx }
        }

        pub async fn execute(&self) -> u64 {
            let conn = self.rx.recv_async().await.unwrap();

            let result = conn.query().await;

            self.tx.send_async(conn).await.ok();

            result
        }
    }
}

// 5. Tokio MPSC channel
mod mpsc_pool {
    use super::*;
    use tokio::sync::mpsc;

    pub struct Pool {
        tx: mpsc::Sender<FakeConn>,
        rx: tokio::sync::Mutex<mpsc::Receiver<FakeConn>>,
    }

    impl Pool {
        pub fn new(size: usize) -> Self {
            let (tx, rx) = mpsc::channel(size);
            for _ in 0..size {
                tx.try_send(next_conn()).ok();
            }
            Pool {
                tx,
                rx: tokio::sync::Mutex::new(rx),
            }
        }

        pub async fn execute(&self) -> u64 {
            let conn = {
                let mut rx = self.rx.lock().await;
                rx.recv().await.unwrap()
            };

            let result = conn.query().await;

            self.tx.send(conn).await.ok();

            result
        }
    }
}

// 6. Deadpool (managed) — industry-standard async pool
mod deadpool_pool {
    use super::*;

    pub struct Manager;

    impl deadpool::managed::Manager for Manager {
        type Type = FakeConn;
        type Error = std::io::Error;

        async fn create(&self) -> Result<FakeConn, Self::Error> {
            Ok(next_conn())
        }

        async fn recycle(
            &self,
            _obj: &mut FakeConn,
            _: &deadpool::managed::Metrics,
        ) -> deadpool::managed::RecycleResult<Self::Error> {
            Ok(())
        }
    }

    pub type Pool = deadpool::managed::Pool<Manager>;

    pub fn new(size: usize) -> Pool {
        Pool::builder(Manager)
            .max_size(size)
            .build()
            .unwrap()
    }

    pub async fn execute(pool: &Pool) -> u64 {
        let conn = pool.get().await.unwrap();
        conn.query().await
    }
}

// ── Benchmark runner ────────────────────────────────────────────

struct BenchResult {
    name: &'static str,
    total_ops: u64,
    elapsed: Duration,
    avg_ns: u64,
    p99_ns: u64,
}

async fn run_bench<F, Fut>(
    name: &'static str,
    concurrency: usize,
    ops_per_task: usize,
    f: F,
) -> BenchResult
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = u64> + Send,
{
    let f = Arc::new(f);
    let all_latencies = Arc::new(Mutex::new(Vec::with_capacity(concurrency * ops_per_task)));

    let start = Instant::now();

    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let f = f.clone();
        let all_latencies = all_latencies.clone();
        handles.push(tokio::spawn(async move {
            let mut local_latencies = Vec::with_capacity(ops_per_task);
            for _ in 0..ops_per_task {
                let t = Instant::now();
                std::hint::black_box(f().await);
                local_latencies.push(t.elapsed().as_nanos() as u64);
            }
            all_latencies.lock().unwrap().extend_from_slice(&local_latencies);
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    let elapsed = start.elapsed();
    let mut latencies = Arc::try_unwrap(all_latencies).unwrap().into_inner().unwrap();
    latencies.sort_unstable();

    let total_ops = latencies.len() as u64;
    let avg_ns = latencies.iter().sum::<u64>() / total_ops;
    let p99_idx = ((latencies.len() as f64) * 0.99) as usize;
    let p99_ns = latencies[p99_idx.min(latencies.len() - 1)];

    BenchResult {
        name,
        total_ops,
        elapsed,
        avg_ns,
        p99_ns,
    }
}

fn print_results(results: &[BenchResult]) {
    println!();
    println!("┌─────────────────────────────┬────────────┬──────────┬──────────┬──────────┐");
    println!("│ Pool Strategy               │  Total Ops │  Ops/sec │  Avg(µs) │  P99(µs) │");
    println!("├─────────────────────────────┼────────────┼──────────┼──────────┼──────────┤");
    for r in results {
        let ops_sec = (r.total_ops as f64 / r.elapsed.as_secs_f64()) as u64;
        println!(
            "│ {:<27} │ {:>10} │ {:>8} │ {:>8.1} │ {:>8.1} │",
            r.name,
            r.total_ops,
            ops_sec,
            r.avg_ns as f64 / 1000.0,
            r.p99_ns as f64 / 1000.0,
        );
    }
    println!("└─────────────────────────────┴────────────┴──────────┴──────────┴──────────┘");
    println!();
}

#[tokio::main]
async fn main() {
    let pool_size: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);
    let concurrency: usize = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(128);
    let ops_per_task: usize = std::env::args()
        .nth(3)
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);

    println!("=== Connection Pool Benchmark ===");
    println!("Pool size: {pool_size}  |  Concurrency: {concurrency}  |  Ops/task: {ops_per_task}");
    println!("Query latency: ~50µs (simulated)");

    CONN_COUNTER.store(0, Ordering::Relaxed);
    let mut results = Vec::new();

    // 1. Mutex<Vec>
    {
        CONN_COUNTER.store(0, Ordering::Relaxed);
        let pool = Arc::new(mutex_pool::Pool::new(pool_size));
        let p = pool.clone();
        results.push(
            run_bench("Mutex<Vec<Conn>>", concurrency, ops_per_task, move || {
                let p = p.clone();
                async move { p.execute().await }
            })
            .await,
        );
    }

    // 2. Semaphore + Mutex
    {
        CONN_COUNTER.store(0, Ordering::Relaxed);
        let pool = Arc::new(semaphore_pool::Pool::new(pool_size));
        let p = pool.clone();
        results.push(
            run_bench("Semaphore + Mutex", concurrency, ops_per_task, move || {
                let p = p.clone();
                async move { p.execute().await }
            })
            .await,
        );
    }

    // 3. Crossbeam ArrayQueue
    {
        CONN_COUNTER.store(0, Ordering::Relaxed);
        let pool = Arc::new(crossbeam_pool::Pool::new(pool_size));
        let p = pool.clone();
        results.push(
            run_bench("Crossbeam ArrayQueue", concurrency, ops_per_task, move || {
                let p = p.clone();
                async move { p.execute().await }
            })
            .await,
        );
    }

    // 4. Flume channel
    {
        CONN_COUNTER.store(0, Ordering::Relaxed);
        let pool = Arc::new(flume_pool::Pool::new(pool_size));
        let p = pool.clone();
        results.push(
            run_bench("Flume (MPMC channel)", concurrency, ops_per_task, move || {
                let p = p.clone();
                async move { p.execute().await }
            })
            .await,
        );
    }

    // 5. Tokio MPSC
    {
        CONN_COUNTER.store(0, Ordering::Relaxed);
        let pool = Arc::new(mpsc_pool::Pool::new(pool_size));
        let p = pool.clone();
        results.push(
            run_bench("Tokio MPSC channel", concurrency, ops_per_task, move || {
                let p = p.clone();
                async move { p.execute().await }
            })
            .await,
        );
    }

    // 6. Deadpool (managed)
    {
        CONN_COUNTER.store(0, Ordering::Relaxed);
        let pool = Arc::new(deadpool_pool::new(pool_size));
        let p = pool.clone();
        results.push(
            run_bench("Deadpool (managed)", concurrency, ops_per_task, move || {
                let p = p.clone();
                async move { deadpool_pool::execute(&p).await }
            })
            .await,
        );
    }

    print_results(&results);
}
