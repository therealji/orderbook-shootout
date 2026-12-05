use std::env;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::thread;
use std::time::{Duration, Instant};

use matching_engine::{Exchange, Order, OrderId, OrderSide, OrderType, Price, Quantity};

const VERIFY_ORDER_COUNT: u64 = 100_000;
const VERIFY_PRICE: Price = 100;
const STANDARD_ORDERS_PER_THREAD: u64 = 10_000_000;
const STANDARD_POOL_SIZE: u64 = 200_000;
const STANDARD_RUNS: usize = 10;
const NUM_SYMBOLS: usize = 10;
const WARMUP_ORDERS_PER_THREAD: u64 = 200_000;
const WARMUP_SPIN: u64 = 100_000_000;

/// A counter padded so that it never shares a cache line with anything else.
/// The workers bump these counters on every trade; if one sat next to data
/// the producer threads read in their submit loop, the two sides would fight
/// over the line and throughput would drop sharply. 128 bytes covers Apple
/// Silicon's 128-byte lines as well as x86's 64.
#[repr(align(128))]
struct Isolated<T>(T);

impl<T> std::ops::Deref for Isolated<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

struct BenchmarkState {
    measure_latency: bool,
    submission_times: Option<Arc<Vec<AtomicI64>>>,
    latencies: Option<Arc<Vec<AtomicI64>>>,
    latency_index: Arc<Isolated<AtomicUsize>>,
}

/// Set by `--threads N`; 0 means "half the logical CPUs".
static THREAD_OVERRIDE: AtomicUsize = AtomicUsize::new(0);

/// Number of producer threads, which is also the number of worker shards.
fn producer_threads() -> i32 {
    let forced = THREAD_OVERRIDE.load(Ordering::Relaxed);
    if forced > 0 {
        return forced as i32;
    }
    let total_cores = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1) as i32;
    std::cmp::max(1, total_cores / 2)
}

/// Producer i drives symbol i on shard i, so there must be at least one
/// symbol per producer. Ten are registered when there are fewer producers
/// than that. (With a fixed ten, producers beyond the tenth would be sending
/// to shards that hold no book for their symbol, and those orders would be
/// dropped while still being counted as throughput.)
fn symbol_count(num_threads: usize) -> usize {
    NUM_SYMBOLS.max(num_threads)
}

fn pin_thread_with_offset(thread_id: i32) {
    Exchange::pin_thread(thread_id + producer_threads());
}

/// Process-wide base for `now_ns`. Forced at the top of `main`, before any
/// timing starts, so the lazy initialisation never lands in a measurement.
static CLOCK_BASE: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Monotonic nanoseconds since `CLOCK_BASE` (the same clock `Instant` uses
/// for the throughput timers), plus 1 so a recorded timestamp is never 0:
/// the latency tables use 0 to mean "unset".
fn now_ns() -> i64 {
    CLOCK_BASE.elapsed().as_nanos() as i64 + 1
}

fn benchmark_worker(
    engine: &Arc<Exchange>,
    orders: &[Order],
    thread_id: i32,
    iterations: u64,
    state: Option<Arc<BenchmarkState>>,
) {
    pin_thread_with_offset(thread_id);

    for _ in 0..iterations {
        for order in orders {
            if let Some(s) = state.as_ref()
                && s.measure_latency
                && let Some(times) = s.submission_times.as_ref()
            {
                let idx = order.id as usize;
                if idx < times.len() {
                    times[idx].store(now_ns(), Ordering::Relaxed);
                }
            }
            engine.submit_order(*order, thread_id);
        }
    }

    engine.drain();
}

fn run_verification() {
    println!();
    println!("=== Running Deterministic Verification Mode ===");

    let num_threads = 2;
    let engine = Exchange::new(num_threads);

    let total_trades = Arc::new(Isolated(AtomicU64::new(0)));
    let total_volume = Arc::new(Isolated(AtomicU64::new(0)));

    {
        let total_trades = total_trades.clone();
        let total_volume = total_volume.clone();
        engine.set_trade_callback(Arc::new(move |trades| {
            total_trades.fetch_add(trades.len() as u64, Ordering::Relaxed);
            for t in trades {
                total_volume.fetch_add(t.quantity as u64, Ordering::Relaxed);
            }
        }));
    }

    let symbol_id = engine.register_symbol("VERIFY", 0);

    let mut buy_orders: Vec<Order> = Vec::with_capacity(VERIFY_ORDER_COUNT as usize);
    let mut sell_orders: Vec<Order> = Vec::with_capacity(VERIFY_ORDER_COUNT as usize);
    for i in 0..VERIFY_ORDER_COUNT {
        // Buyers and sellers use distinct accounts so STP (production
        // semantics) never fires and the 100k x 100k determinism check holds.
        buy_orders.push(Order::new(
            i + 1,
            1,
            symbol_id,
            OrderSide::Buy,
            OrderType::Limit,
            VERIFY_PRICE,
            1,
        ));
        sell_orders.push(Order::new(
            i + 1 + VERIFY_ORDER_COUNT,
            2,
            symbol_id,
            OrderSide::Sell,
            OrderType::Limit,
            VERIFY_PRICE,
            1,
        ));
    }

    println!("Submitting {VERIFY_ORDER_COUNT} BUY orders...");
    benchmark_worker(&engine, &buy_orders, 0, 1, None);

    thread::sleep(Duration::from_millis(100));

    println!("Submitting {VERIFY_ORDER_COUNT} SELL orders...");
    benchmark_worker(&engine, &sell_orders, 0, 1, None);
    println!("Waiting for matching...");
    thread::sleep(Duration::from_secs(2));

    let trades = total_trades.load(Ordering::SeqCst);
    let vol = total_volume.load(Ordering::SeqCst);

    println!("Verification Results:");
    println!("  Expected Trades: {VERIFY_ORDER_COUNT}");
    println!("  Actual Trades:   {trades}");
    println!("  Expected Volume: {VERIFY_ORDER_COUNT}");
    println!("  Actual Volume:   {vol}");

    if trades == VERIFY_ORDER_COUNT && vol == VERIFY_ORDER_COUNT {
        println!("[PASS] Verification Successful!");
        engine.stop();
    } else {
        println!("[FAIL] Verification Failed!");
        engine.stop();
        std::process::exit(1);
    }
}

fn read_csv(filename: &str, symbol_id: i32) -> Vec<Order> {
    let mut orders = Vec::new();
    let file = match File::open(filename) {
        Ok(f) => f,
        Err(_) => {
            eprintln!("Failed to open file: {filename}");
            return orders;
        }
    };
    let reader = BufReader::new(file);

    let mut next_id: OrderId = 1;
    let mut first = true;
    for line in reader.lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => continue,
        };
        if first {
            first = false;
            continue;
        }
        if line.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = line.split(',').collect();
        if tokens.len() < 5 {
            continue;
        }
        let type_str = tokens[1];
        let side_str = tokens[2];
        let price_float: f64 = tokens[3].parse().unwrap_or(0.0);
        let qty_float: f64 = tokens[4].parse().unwrap_or(0.0);
        let price = (price_float * 100.0) as Price;
        let mut qty = (qty_float * 10000.0) as Quantity;
        if qty == 0 {
            qty = 1;
        }
        let side = if side_str == "B" {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        if type_str == "C" {
            continue;
        }
        // Unique account per order: STP is exercised but never fires.
        orders.push(Order::new(
            next_id,
            next_id,
            symbol_id,
            side,
            OrderType::Limit,
            price,
            qty,
        ));
        next_id += 1;
    }

    println!("Loaded {} orders from {filename}", orders.len());
    orders
}

fn run_replay(filename: &str) {
    println!("=== Running Replay Mode ===");
    println!("Loading market data from {filename}...");

    let engine = Exchange::new(1);
    let symbol_id = engine.register_symbol("REPLAY", 0);

    let orders = read_csv(filename, symbol_id);
    if orders.is_empty() {
        eprintln!("No orders loaded. Exiting.");
        engine.stop();
        return;
    }

    println!("Starting replay of {} orders...", orders.len());

    let mut iterations = 10_000_000_u64 / orders.len().max(1) as u64;
    if iterations < 1 {
        iterations = 1;
    }

    println!(
        "Replaying dataset {iterations} times ({} total ops)...",
        orders.len() as u64 * iterations
    );

    let start = Instant::now();
    benchmark_worker(&engine, &orders, 0, iterations, None);
    let elapsed = start.elapsed();

    let total_ops = orders.len() as u64 * iterations;
    let tput = (total_ops as f64 / elapsed.as_secs_f64()) as u64;

    println!("Replay Complete:");
    println!("  Time: {}s", elapsed.as_secs_f64());
    println!("  Total Ops: {total_ops}");
    println!("  Throughput: {tput} orders/sec");

    engine.stop();
}

// LCG-based uniform integer distribution, seeded per-thread.
struct ThreadRng {
    state: u64,
}

impl ThreadRng {
    fn new(seed: u64) -> Self {
        Self {
            state: seed.wrapping_add(0x9E3779B97F4A7C15),
        }
    }

    fn next_u64(&mut self) -> u64 {
        // SplitMix64
        let mut z = self.state.wrapping_add(0x9E3779B97F4A7C15);
        self.state = z;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }

    fn uniform_inclusive(&mut self, low: u64, high: u64) -> u64 {
        if high <= low {
            return low;
        }
        let range = high - low + 1;
        low + self.next_u64() % range
    }
}

fn run_standard(measure_latency: bool) {
    let num_threads = producer_threads();
    let num_threads_u = num_threads as usize;
    let num_symbols = symbol_count(num_threads_u);

    let orders_per_thread = STANDARD_ORDERS_PER_THREAD;
    let pool_size = STANDARD_POOL_SIZE;
    let iterations = orders_per_thread / pool_size;

    let total_orders = (num_threads_u as u64) * orders_per_thread;

    println!("Running Warmup Phase with {num_threads} threads...");
    {
        let warmup = Exchange::new(num_threads_u);

        // Burn some CPU cycles so the OS settles into its thermal state.
        let mut spin: i64 = 0;
        for k in 0..WARMUP_SPIN {
            spin = spin.wrapping_add(k as i64);
        }
        std::hint::black_box(spin);

        let mut handles = Vec::with_capacity(num_threads_u);
        for i in 0..num_threads_u {
            let warmup = warmup.clone();
            handles.push(thread::spawn(move || {
                let warmup_sym_id = warmup.register_symbol("WARMUP", 0);
                for j in 0..WARMUP_ORDERS_PER_THREAD {
                    let order = Order::new(
                        j,
                        0,
                        warmup_sym_id,
                        OrderSide::Buy,
                        OrderType::Limit,
                        100,
                        1,
                    );
                    warmup.submit_order(order, i as i32);
                }
                warmup.flush();
            }));
        }
        for h in handles {
            let _ = h.join();
        }
        warmup.stop();
    }
    println!("Warmup complete.");

    println!("Preparing benchmark with {num_threads} threads...");
    if measure_latency {
        println!("Latency measurement ENABLED (expect lower throughput).");
    } else {
        println!("Latency measurement DISABLED (max throughput).");
    }
    println!("Pre-generating orders...");

    let state = if measure_latency {
        let mut sub_vec = Vec::with_capacity((total_orders + 1) as usize);
        for _ in 0..(total_orders + 1) {
            sub_vec.push(AtomicI64::new(0));
        }
        let mut lat_vec = Vec::with_capacity(total_orders as usize);
        for _ in 0..total_orders {
            lat_vec.push(AtomicI64::new(0));
        }
        Some(Arc::new(BenchmarkState {
            measure_latency: true,
            submission_times: Some(Arc::new(sub_vec)),
            latencies: Some(Arc::new(lat_vec)),
            latency_index: Arc::new(Isolated(AtomicUsize::new(0))),
        }))
    } else {
        None
    };

    let mut thread_orders: Vec<Vec<Order>> = Vec::with_capacity(num_threads_u);
    for i in 0..num_threads_u {
        let mut pool = Vec::with_capacity(pool_size as usize);
        let mut rng = ThreadRng::new(i as u64);
        for j in 0..pool_size {
            let side_v = rng.uniform_inclusive(0, 1);
            let side = if side_v == 0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let price = rng.uniform_inclusive(10000, 10020) as Price;
            let qty = rng.uniform_inclusive(1, 100) as Quantity;
            let id = (i as u64 * pool_size) + j + 1;
            let symbol_id = (i % num_symbols) as i32;
            // Account = order id: unique per pool entry, so STP is exercised
            // but never fires and the matched flow equals the pre-parity run.
            pool.push(Order::new(
                id,
                id,
                symbol_id,
                side,
                OrderType::Limit,
                price,
                qty,
            ));
        }
        thread_orders.push(pool);
    }

    println!("Starting benchmark (10 runs)....");

    let mut throughputs: Vec<u64> = Vec::with_capacity(STANDARD_RUNS);

    let engine = Exchange::new(num_threads_u);
    for s in 0..num_symbols {
        engine.register_symbol(&format!("SYM-{s}"), -1);
    }

    for run in 0..STANDARD_RUNS {
        if run > 0 {
            engine.reset();
        }

        let start = Instant::now();
        let total_trades = Arc::new(Isolated(AtomicU64::new(0)));

        if let Some(s) = state.as_ref() {
            s.latency_index.store(0, Ordering::SeqCst);
        }

        {
            let total_trades = total_trades.clone();
            let state_cb = state.clone();
            engine.set_trade_callback(Arc::new(move |trades| {
                total_trades.fetch_add(trades.len() as u64, Ordering::Relaxed);
                if let Some(s) = state_cb.as_ref()
                    && s.measure_latency
                    && let (Some(times), Some(lats)) =
                        (s.submission_times.as_ref(), s.latencies.as_ref())
                {
                    let n = now_ns();
                    for trade in trades {
                        let taker_idx = trade.taker_order_id as usize;
                        if taker_idx >= times.len() {
                            continue;
                        }
                        let submit_time = times[taker_idx].load(Ordering::Relaxed);
                        if submit_time > 0 {
                            let idx = s.latency_index.fetch_add(1, Ordering::Relaxed);
                            if idx < lats.len() {
                                lats[idx].store(n - submit_time, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }));
        }

        // Spawn worker threads
        let mut handles = Vec::with_capacity(num_threads_u);
        for (i, pool) in thread_orders.iter().enumerate().take(num_threads_u) {
            let engine = engine.clone();
            let orders = pool.clone();
            let state_inner = state.clone();
            handles.push(thread::spawn(move || {
                benchmark_worker(&engine, &orders, i as i32, iterations, state_inner);
            }));
        }
        for h in handles {
            let _ = h.join();
        }

        let elapsed = start.elapsed();
        let secs = elapsed.as_secs_f64();
        let tput = (total_orders as f64 / secs) as u64;
        throughputs.push(tput);

        let total_wait_ns: i128 = 0;
        let avg_wait_ns = total_wait_ns as f64 / total_orders as f64;

        println!(
            "Run {}: {secs} seconds. Throughput: {tput} orders/second",
            run + 1
        );
        println!("  Trades Executed: {}", total_trades.load(Ordering::SeqCst));
        println!("  Backpressure (Wait): Total={total_wait_ns}ns Avg={avg_wait_ns}ns/order");

        if let Some(s) = state.as_ref()
            && s.measure_latency
            && let Some(lats) = s.latencies.as_ref()
        {
            let num_latencies = s.latency_index.load(Ordering::SeqCst).min(lats.len());
            if num_latencies > 0 {
                let mut sorted: Vec<i64> = (0..num_latencies)
                    .map(|i| lats[i].load(Ordering::Relaxed))
                    .collect();
                sorted.sort_unstable();
                let p50 = sorted[(num_latencies as f64 * 0.50) as usize];
                let p99 = sorted[(num_latencies as f64 * 0.99) as usize];
                let max_lat = sorted[num_latencies - 1];
                let avg_lat: i64 = (sorted.iter().map(|&v| v as i128).sum::<i128>()
                    / num_latencies as i128) as i64;
                println!("  Latency (ns): Avg={avg_lat} P50={p50} P99={p99} Max={max_lat}");
            } else {
                println!("  No trades recorded (latencies).");
            }
        }
    }

    engine.stop();

    let min_tput = *throughputs.iter().min().unwrap();
    let max_tput = *throughputs.iter().max().unwrap();
    let sum: u64 = throughputs.iter().sum();
    let avg_tput = sum / throughputs.len() as u64;

    println!();
    println!("--- Benchmark Summary (10 Runs) ---");
    println!("Average Throughput: {avg_tput} orders/second");
    println!("Minimum Throughput: {min_tput} orders/second");
    println!("Maximum Throughput: {max_tput} orders/second");
}

fn run_rate_curve() {
    println!(
        "target_rate,actual_throughput,trades,avg_lat_ns,p50_lat_ns,p99_lat_ns,max_lat_ns,sample_count"
    );
    use std::io::Write;
    let _ = std::io::stdout().flush();

    let rates: Vec<u64> = vec![
        1_000_000,
        2_000_000,
        5_000_000,
        10_000_000,
        20_000_000,
        40_000_000,
        60_000_000,
        80_000_000,
        100_000_000,
        120_000_000,
        140_000_000,
        160_000_000,
        180_000_000,
        200_000_000,
    ];

    let num_threads = producer_threads();
    let num_threads_u = num_threads as usize;
    let num_symbols = symbol_count(num_threads_u);
    eprintln!("Running rate-curve benchmark with {num_threads} threads...");

    const MAX_ORDERS_PER_TEST: u64 = 10_000_000;
    let max_orders_per_thread = MAX_ORDERS_PER_TEST / num_threads_u as u64;
    let max_duration_per_test: f64 = 1.0;
    let pool_size: u64 = 200_000;
    let pace_batch: u64 = 256;

    // Pre-generate order pool
    let mut thread_orders: Vec<Vec<Order>> = Vec::with_capacity(num_threads_u);
    for i in 0..num_threads_u {
        let mut pool = Vec::with_capacity(pool_size as usize);
        let mut rng = ThreadRng::new(i as u64);
        for j in 0..pool_size {
            let side_val = rng.uniform_inclusive(0, 1);
            let side = if side_val == 0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let price = rng.uniform_inclusive(10000, 10020) as Price;
            let qty = rng.uniform_inclusive(1, 100) as Quantity;
            let symbol_id = (i % num_symbols) as i32;
            // Unique account per pool entry (entries have a fixed side, so a
            // reused entry can never self-cross): STP never fires.
            let account = (i as u64) * pool_size + j + 1;
            pool.push(Order::new(
                0,
                account,
                symbol_id,
                side,
                OrderType::Limit,
                price,
                qty,
            ));
        }
        thread_orders.push(pool);
    }

    // Allocate latency tracking buffers (reused across rate tests)
    let submission_times: Arc<Vec<AtomicI64>> = {
        let mut v = Vec::with_capacity((MAX_ORDERS_PER_TEST + 1) as usize);
        for _ in 0..=MAX_ORDERS_PER_TEST {
            v.push(AtomicI64::new(0));
        }
        Arc::new(v)
    };
    let latencies: Arc<Vec<AtomicI64>> = {
        let mut v = Vec::with_capacity(MAX_ORDERS_PER_TEST as usize);
        for _ in 0..MAX_ORDERS_PER_TEST {
            v.push(AtomicI64::new(0));
        }
        Arc::new(v)
    };
    let latency_index = Arc::new(Isolated(AtomicUsize::new(0)));

    // Warmup
    eprintln!("Warmup...");
    {
        let warmup = Exchange::new(num_threads_u);
        let mut handles = Vec::with_capacity(num_threads_u);
        for i in 0..num_threads_u {
            let warmup = warmup.clone();
            handles.push(thread::spawn(move || {
                let sym = warmup.register_symbol("WARMUP", 0);
                for j in 0..200_000u64 {
                    warmup.submit_order(
                        Order::new(j, 0, sym, OrderSide::Buy, OrderType::Limit, 100, 1),
                        i as i32,
                    );
                }
                warmup.flush();
            }));
        }
        for h in handles {
            let _ = h.join();
        }
        warmup.stop();
    }

    let engine = Exchange::new(num_threads_u);
    for s in 0..num_symbols {
        engine.register_symbol(&format!("SYM-{s}"), -1);
    }

    for &target_rate in &rates {
        engine.reset();

        for t in submission_times.iter() {
            t.store(0, Ordering::Relaxed);
        }
        latency_index.store(0, Ordering::SeqCst);
        let total_trades = Arc::new(Isolated(AtomicU64::new(0)));

        {
            let total_trades = total_trades.clone();
            let submission_times = submission_times.clone();
            let latencies = latencies.clone();
            let latency_index = latency_index.clone();
            engine.set_trade_callback(Arc::new(move |trades| {
                total_trades.fetch_add(trades.len() as u64, Ordering::Relaxed);
                let n = now_ns();
                for trade in trades {
                    let idx = trade.taker_order_id as usize;
                    if idx > MAX_ORDERS_PER_TEST as usize {
                        continue;
                    }
                    let submit_time = submission_times[idx].load(Ordering::Relaxed);
                    if submit_time > 0 {
                        let li = latency_index.fetch_add(1, Ordering::Relaxed);
                        if li < latencies.len() {
                            latencies[li].store(n - submit_time, Ordering::Relaxed);
                        }
                    }
                }
            }));
        }

        let per_thread_rate = std::cmp::max(1, target_rate / num_threads_u as u64);
        let target_orders = (per_thread_rate as f64 * max_duration_per_test) as u64;
        let per_thread_orders =
            std::cmp::max(1, std::cmp::min(target_orders, max_orders_per_thread));

        let start = Instant::now();
        let mut handles = Vec::with_capacity(num_threads_u);
        for (i, pool) in thread_orders.iter().enumerate().take(num_threads_u) {
            let engine = engine.clone();
            let orders = pool.clone();
            let submission_times = submission_times.clone();
            handles.push(thread::spawn(move || {
                let t_start = Instant::now();
                let batch_delta_ns = (pace_batch as f64) * 1e9 / per_thread_rate as f64;
                let id_offset = (i as u64) * max_orders_per_thread;
                let mut j: u64 = 0;
                let mut batch_idx: u64 = 0;
                while j < per_thread_orders {
                    let target_time = t_start
                        + Duration::from_nanos(((batch_idx as f64) * batch_delta_ns) as u64);
                    while Instant::now() < target_time {
                        // spin
                    }
                    let burst_end = std::cmp::min(j + pace_batch, per_thread_orders);
                    while j < burst_end {
                        let mut order = orders[(j as usize) % orders.len()];
                        order.id = id_offset + j + 1;
                        if order.id > MAX_ORDERS_PER_TEST {
                            j += 1;
                            continue;
                        }
                        submission_times[order.id as usize].store(now_ns(), Ordering::Relaxed);
                        engine.submit_order(order, i as i32);
                        j += 1;
                    }
                    batch_idx += 1;
                }
                engine.drain();
            }));
        }
        for h in handles {
            let _ = h.join();
        }
        let elapsed = start.elapsed();
        let elapsed_s = elapsed.as_secs_f64();
        let total_orders = num_threads_u as u64 * per_thread_orders;
        let actual_tput = (total_orders as f64 / elapsed_s) as u64;

        let num_lats = std::cmp::min(latency_index.load(Ordering::SeqCst), latencies.len());
        let mut p50: i64 = 0;
        let mut p99: i64 = 0;
        let mut max_lat: i64 = 0;
        let mut avg: i64 = 0;
        if num_lats > 0 {
            let mut sorted: Vec<i64> = latencies[..num_lats]
                .iter()
                .map(|a| a.load(Ordering::Relaxed))
                .collect();
            sorted.sort_unstable();
            p50 = sorted[(num_lats as f64 * 0.50) as usize];
            p99 = sorted[(num_lats as f64 * 0.99) as usize];
            max_lat = sorted[num_lats - 1];
            let sum: i128 = sorted.iter().map(|&v| v as i128).sum();
            avg = (sum / num_lats as i128) as i64;
        }

        println!(
            "{target_rate},{actual_tput},{},{avg},{p50},{p99},{max_lat},{num_lats}",
            total_trades.load(Ordering::SeqCst)
        );
        let _ = std::io::stdout().flush();
        eprintln!(
            "  target={target_rate} actual={actual_tput} p99={p99}ns trades={}",
            total_trades.load(Ordering::SeqCst)
        );
    }

    engine.stop();
}

fn run_memory_curve() {
    use std::io::Write;
    println!(
        "chaff_count,p50_match_lat_ns,p99_match_lat_ns,max_match_lat_ns,avg_match_lat_ns,trials"
    );
    let _ = std::io::stdout().flush();
    eprintln!("Running memory-curve benchmark...");

    let chaff_counts: Vec<usize> = vec![0, 100, 500, 1000, 5000, 10000, 20000, 50000];
    let k_trials: usize = 30;
    let price: Price = 10000;
    let max_ids: u64 = 5_000_000;

    let submission_times: Arc<Vec<AtomicI64>> = {
        let mut v = Vec::with_capacity(max_ids as usize);
        for _ in 0..max_ids {
            v.push(AtomicI64::new(0));
        }
        Arc::new(v)
    };
    let latency_buf: Arc<Vec<AtomicI64>> = {
        let mut v = Vec::with_capacity(k_trials * 4);
        for _ in 0..(k_trials * 4) {
            v.push(AtomicI64::new(0));
        }
        Arc::new(v)
    };
    let latency_index = Arc::new(Isolated(AtomicUsize::new(0)));

    let engine = Exchange::new(1);
    let sym = engine.register_symbol("MEM", 0);

    {
        let submission_times = submission_times.clone();
        let latency_buf = latency_buf.clone();
        let latency_index = latency_index.clone();
        let max_ids_local = max_ids;
        engine.set_trade_callback(Arc::new(move |trades| {
            let n = now_ns();
            for t in trades {
                let tid = t.taker_order_id;
                if tid >= max_ids_local {
                    continue;
                }
                let submit_time = submission_times[tid as usize].load(Ordering::Relaxed);
                if submit_time > 0 {
                    let idx = latency_index.fetch_add(1, Ordering::Relaxed);
                    if idx < latency_buf.len() {
                        latency_buf[idx].store(n - submit_time, Ordering::Relaxed);
                    }
                }
            }
        }));
    }

    let mut next_id: u64 = 1;

    for &chaff_count in &chaff_counts {
        let mut trials: Vec<i64> = Vec::with_capacity(k_trials);

        for _trial in 0..k_trials {
            engine.reset();

            // Bookend 1: persistent ask
            let ask_first = next_id;
            next_id += 1;
            // Asks (bookends + chaff) on account 1, the big bid on account
            // 2 — so the match is never STP-blocked.
            engine.submit_order(
                Order::new(
                    ask_first,
                    1,
                    sym,
                    OrderSide::Sell,
                    OrderType::Limit,
                    price,
                    1,
                ),
                -1,
            );

            for _i in 0..chaff_count {
                let chaff = next_id;
                next_id += 1;
                engine.submit_order(
                    Order::new(chaff, 1, sym, OrderSide::Sell, OrderType::Limit, price, 1),
                    -1,
                );
                engine.cancel_order(sym, 1, chaff);
            }

            let ask_last = next_id;
            next_id += 1;
            engine.submit_order(
                Order::new(
                    ask_last,
                    1,
                    sym,
                    OrderSide::Sell,
                    OrderType::Limit,
                    price,
                    1,
                ),
                -1,
            );

            engine.drain();

            latency_index.store(0, Ordering::SeqCst);
            let bid = next_id;
            next_id += 1;
            if bid >= max_ids {
                eprintln!("  ran out of submission_times slots");
                break;
            }
            submission_times[bid as usize].store(now_ns(), Ordering::Relaxed);
            engine.submit_order(
                Order::new(bid, 2, sym, OrderSide::Buy, OrderType::Limit, price, 2),
                -1,
            );
            engine.drain();

            if latency_index.load(Ordering::SeqCst) > 0 {
                trials.push(latency_buf[0].load(Ordering::Relaxed));
            }
        }

        if trials.is_empty() {
            eprintln!("  chaff={chaff_count}: no samples");
            continue;
        }

        trials.sort_unstable();
        let p50 = trials[trials.len() * 50 / 100];
        let p99_idx = (trials.len() * 99) / 100;
        let p99_idx = if p99_idx >= trials.len() {
            trials.len() - 1
        } else {
            p99_idx
        };
        let p99 = trials[p99_idx];
        let max_lat = trials[trials.len() - 1];
        let sum: i128 = trials.iter().map(|&v| v as i128).sum();
        let avg = (sum / trials.len() as i128) as i64;

        println!("{chaff_count},{p50},{p99},{max_lat},{avg},{}", trials.len());
        let _ = std::io::stdout().flush();
        eprintln!(
            "  chaff={chaff_count} p50={p50}ns p99={p99}ns trials={}",
            trials.len()
        );
    }

    engine.stop();
}

fn main() {
    // Pin the latency clock's base before anything is timed.
    LazyLock::force(&CLOCK_BASE);

    let args: Vec<String> = env::args().collect();
    let mut verify_mode = false;
    let mut measure_latency = false;
    let mut rate_curve_mode = false;
    let mut memory_curve_mode = false;

    // Options that must take effect before any mode starts.
    if let Some(pos) = args.iter().position(|a| a == "--threads") {
        match args.get(pos + 1).and_then(|v| v.parse::<usize>().ok()) {
            Some(n) if n >= 1 => THREAD_OVERRIDE.store(n, Ordering::Relaxed),
            _ => {
                eprintln!("Error: --threads requires a positive number");
                std::process::exit(1);
            }
        }
    }

    let mut i = 1;
    while i < args.len() {
        let arg = &args[i];
        match arg.as_str() {
            "--latency" | "-l" => {
                measure_latency = true;
            }
            "--verify" | "-v" => {
                verify_mode = true;
            }
            "--rate-curve" => {
                rate_curve_mode = true;
            }
            "--memory-curve" => {
                memory_curve_mode = true;
            }
            "--threads" => {
                // Value is consumed by the pre-scan above.
            }
            "--replay" => {
                if i + 1 < args.len() {
                    run_replay(&args[i + 1]);
                    return;
                } else {
                    eprintln!("Error: --replay requires a filename");
                    std::process::exit(1);
                }
            }
            _ => {}
        }
        i += 1;
    }

    if memory_curve_mode {
        run_memory_curve();
        return;
    }

    if rate_curve_mode {
        run_rate_curve();
        return;
    }

    if verify_mode {
        run_verification();
        return;
    }

    let _ = measure_latency;
    run_standard(measure_latency);
}
