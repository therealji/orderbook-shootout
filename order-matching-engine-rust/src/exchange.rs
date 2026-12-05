use std::cell::{RefCell, UnsafeCell};
use std::collections::HashMap;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::matching::StandardMatchingStrategy;
use crate::order::{AccountId, Order, OrderId, Trade};
use crate::orderbook::OrderBook;
use crate::ringbuf::RingBuffer;

pub const PRODUCER_BATCH_SIZE: usize = 256;
pub const RING_BUFFER_CAPACITY: usize = 65_536;

pub type TradeCallback = Arc<dyn Fn(&[Trade]) + Send + Sync>;

/// A read-only job run against one book on its shard's worker thread (see
/// `Exchange::with_book`). The argument is `None` when the shard does not
/// own a book for the requested symbol.
type BookQuery = Box<dyn FnOnce(Option<&OrderBook>) + Send>;

/// How often a `with_book` caller re-checks the stopped flag while waiting
/// for its reply. Only matters when the exchange is being stopped.
const QUERY_POLL: Duration = Duration::from_millis(10);

#[derive(Copy, Clone)]
#[repr(C)]
pub enum Command {
    Add(Order),
    Cancel {
        order_id: OrderId,
        account_id: AccountId,
        symbol_id: i32,
    },
    Register {
        symbol_id: i32,
    },
    Stop,
    Reset,
    /// Run the pending `BookQuery` registered under `request_id` against
    /// the book for `symbol_id`. The closure itself is not `Copy`, so it
    /// waits in the shard's `pending_queries` map and only its id travels
    /// through the ring.
    Query {
        request_id: u64,
        symbol_id: i32,
    },
}

// SAFETY: Command is Copy and contains only POD-like values
unsafe impl Send for Command {}

#[repr(align(128))]
pub struct Shard {
    pub queue: RingBuffer<Command>,
    pub books: UnsafeCell<Vec<Option<Box<OrderBook>>>>,
    pub matching_strategy: StandardMatchingStrategy,
    pub trade_buffer: UnsafeCell<Vec<Trade>>,
    pub on_trade: Arc<RwLock<Option<TradeCallback>>>,
    /// Closures waiting to be run by the worker, keyed by the request id
    /// carried in `Command::Query`.
    pending_queries: Mutex<HashMap<u64, BookQuery>>,
}

// SAFETY:
// - `books` and `trade_buffer` are touched only by this shard's worker
//   thread while it is running. Other threads never dereference them
//   while the worker is alive: live reads go through `Exchange::with_book`
//   (which runs on the worker), and `Exchange::get_order_book` hands out a
//   shared reference only after `Exchange::stop()` has joined the worker,
//   at which point nothing mutates the books any more.
// - `queue`, `on_trade` and `pending_queries` are individually thread-safe.
unsafe impl Send for Shard {}
unsafe impl Sync for Shard {}

fn lock_pending(shard: &Shard) -> MutexGuard<'_, HashMap<u64, BookQuery>> {
    // A poisoned map only means a query closure panicked; the map itself
    // is still structurally sound.
    shard
        .pending_queries
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

struct SymbolRegistry {
    name_to_id: HashMap<String, i32>,
    id_to_name: Vec<String>,
    id_to_shard: Vec<usize>,
}

pub struct Exchange {
    shards: Vec<Arc<Shard>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    on_trade: Arc<RwLock<Option<TradeCallback>>>,
    symbols: RwLock<SymbolRegistry>,
    /// Serialises the creation of NEW symbols (see `register_symbol`). It
    /// is the only lock held while a `Register` command waits for queue
    /// space; the symbol table itself is never locked across a push.
    registration: Mutex<()>,
    /// Set at the start of `stop()`.
    stopped: AtomicBool,
    /// Set at the end of `stop()`, once every worker has been joined.
    joined: AtomicBool,
    next_query_id: AtomicU64,
}

thread_local! {
    static LOCAL_BATCHES: RefCell<Vec<Vec<Command>>> = const { RefCell::new(Vec::new()) };
}

impl Exchange {
    pub fn new(num_workers: usize) -> Arc<Self> {
        let mut nw = num_workers;
        if nw == 0 {
            nw = thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1);
        }
        if nw == 0 {
            nw = 1;
        }

        let on_trade: Arc<RwLock<Option<TradeCallback>>> = Arc::new(RwLock::new(None));

        let shards: Vec<Arc<Shard>> = (0..nw)
            .map(|_| {
                Arc::new(Shard {
                    queue: RingBuffer::new(RING_BUFFER_CAPACITY),
                    books: UnsafeCell::new(Vec::new()),
                    matching_strategy: StandardMatchingStrategy::new(),
                    trade_buffer: UnsafeCell::new(Vec::new()),
                    on_trade: on_trade.clone(),
                    pending_queries: Mutex::new(HashMap::new()),
                })
            })
            .collect();

        let exchange = Arc::new(Self {
            shards,
            workers: Mutex::new(Vec::new()),
            on_trade,
            symbols: RwLock::new(SymbolRegistry {
                name_to_id: HashMap::new(),
                id_to_name: Vec::new(),
                id_to_shard: Vec::new(),
            }),
            registration: Mutex::new(()),
            stopped: AtomicBool::new(false),
            joined: AtomicBool::new(false),
            next_query_id: AtomicU64::new(1),
        });

        // Spawn worker threads
        let mut workers = Vec::with_capacity(nw);
        for shard_id in 0..nw {
            let shard = exchange.shards[shard_id].clone();
            let handle = thread::Builder::new()
                .name(format!("matching-shard-{shard_id}"))
                .spawn(move || worker_loop(shard_id, shard))
                .expect("failed to spawn worker thread");
            workers.push(handle);
        }
        *exchange.workers.lock().unwrap() = workers;

        exchange
    }

    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }

    /// Register `symbol` (idempotent) and return its id. The book itself
    /// is created by the owning shard's worker when it reaches the
    /// `Register` command.
    ///
    /// Ordering guarantee: the id becomes visible to other threads only
    /// AFTER the `Register` command is in the shard's queue, so no
    /// `Add`/`Cancel`/`Query` for the symbol can get ahead of it.
    ///
    /// Locking: an existing symbol is resolved under the table's read
    /// lock. A new one is created under the `registration` mutex, which
    /// serialises creations; the `Register` is enqueued with NO table lock
    /// held (the push may have to wait for queue space, and the worker
    /// that makes room may itself need the table, e.g. a trade callback
    /// resolving a symbol name), and only then is the table write-locked,
    /// briefly, to publish the new entry.
    pub fn register_symbol(&self, symbol: &str, shard_id: i32) -> i32 {
        // (1) Fast path: the symbol already exists.
        {
            let reg = self.symbols.read().unwrap();
            if let Some(&existing) = reg.name_to_id.get(symbol) {
                return existing;
            }
        }

        // (2) One creation at a time; re-check now that we hold the mutex
        // (another thread may have created it while we waited).
        let _registering = self.registration.lock().unwrap_or_else(|e| e.into_inner());
        let id = {
            let reg = self.symbols.read().unwrap();
            if let Some(&existing) = reg.name_to_id.get(symbol) {
                return existing;
            }
            // Stable until we publish: only the holder of `registration`
            // ever grows the table.
            reg.id_to_name.len() as i32
        };
        let target = if shard_id < 0 || (shard_id as usize) >= self.shards.len() {
            (id as usize) % self.shards.len()
        } else {
            shard_id as usize
        };

        // (3) Enqueue the Register with no table lock held. Nobody else
        // knows `id` yet. After stop() there is no worker left to make
        // room (or to create the book); the push then gives up and the id
        // is still handed out.
        self.push_unless_stopped(target, Command::Register { symbol_id: id });

        // (4) Publish. From here on other threads can resolve the symbol,
        // and whatever they enqueue for it lands behind the Register.
        {
            let mut reg = self.symbols.write().unwrap();
            reg.name_to_id.insert(symbol.to_string(), id);
            reg.id_to_name.push(symbol.to_string());
            reg.id_to_shard.push(target);
        }
        id
        // (5) `_registering` is released here.
    }

    pub fn submit_order(&self, order: Order, shard_hint: i32) -> Duration {
        let symbol_id = order.symbol_id;
        let shard_id_opt = if shard_hint >= 0 && (shard_hint as usize) < self.shards.len() {
            Some(shard_hint as usize)
        } else {
            let reg = self.symbols.read().unwrap();
            if symbol_id >= 0 && (symbol_id as usize) < reg.id_to_shard.len() {
                Some(reg.id_to_shard[symbol_id as usize])
            } else {
                None
            }
        };
        let shard_id = match shard_id_opt {
            Some(s) => s,
            None => return Duration::ZERO,
        };

        let mut wait = Duration::ZERO;
        let cmd = Command::Add(order);
        LOCAL_BATCHES.with(|b| {
            let mut b = b.borrow_mut();
            if b.len() != self.shards.len() {
                b.resize_with(self.shards.len(), || {
                    Vec::with_capacity(PRODUCER_BATCH_SIZE)
                });
            }
            let batch = &mut b[shard_id];
            batch.push(cmd);
            if batch.len() == PRODUCER_BATCH_SIZE {
                let start = Instant::now();
                while !self.shards[shard_id].queue.push_batch(batch) {
                    thread::yield_now();
                }
                wait = start.elapsed();
                batch.clear();
            }
        });
        wait
    }

    pub fn submit_orders(&self, orders: &[Order], shard_hint: i32) {
        for order in orders {
            self.submit_order(*order, shard_hint);
        }
    }

    pub fn cancel_order(&self, symbol_id: i32, account_id: AccountId, order_id: OrderId) {
        let shard_id_opt = {
            let reg = self.symbols.read().unwrap();
            if symbol_id >= 0 && (symbol_id as usize) < reg.id_to_shard.len() {
                Some(reg.id_to_shard[symbol_id as usize])
            } else {
                None
            }
        };
        let shard_id = match shard_id_opt {
            Some(s) => s,
            None => return,
        };

        let cmd = Command::Cancel {
            order_id,
            account_id,
            symbol_id,
        };
        LOCAL_BATCHES.with(|b| {
            let mut b = b.borrow_mut();
            if b.len() != self.shards.len() {
                b.resize_with(self.shards.len(), || {
                    Vec::with_capacity(PRODUCER_BATCH_SIZE)
                });
            }
            let batch = &mut b[shard_id];
            batch.push(cmd);
            if batch.len() == PRODUCER_BATCH_SIZE {
                while !self.shards[shard_id].queue.push_batch(batch) {
                    thread::yield_now();
                }
                batch.clear();
            }
        });
    }

    pub fn flush(&self) {
        LOCAL_BATCHES.with(|b| {
            let mut b = b.borrow_mut();
            for (i, batch) in b.iter_mut().enumerate() {
                if !batch.is_empty() && i < self.shards.len() {
                    while !self.shards[i].queue.push_batch(batch) {
                        thread::yield_now();
                    }
                    batch.clear();
                }
            }
        });
    }

    pub fn drain(&self) {
        self.flush();
        for shard in &self.shards {
            while !shard.queue.is_empty() {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }

    pub fn reset(&self) {
        for shard in &self.shards {
            shard.queue.push_block(Command::Reset);
        }
        thread::sleep(Duration::from_millis(20));
    }

    pub fn stop(&self) {
        if self.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        self.flush();
        for shard in &self.shards {
            shard.queue.push_block(Command::Stop);
        }
        let workers = std::mem::take(&mut *self.workers.lock().unwrap());
        for w in workers {
            let _ = w.join();
        }
        // From here on no thread mutates any book: `get_order_book` may
        // hand out shared references.
        self.joined.store(true, Ordering::SeqCst);
    }

    /// Run a read-only closure against the book for `symbol_id` ON the
    /// owning shard's worker thread and return its result.
    ///
    /// The request travels through the shard's ring buffer like any other
    /// command, so the closure observes the effect of every command that
    /// was pushed to that shard before it — including this thread's own
    /// not-yet-flushed batch for the shard, which is flushed first. The
    /// caller blocks until the worker has run the closure. This is the
    /// only way to read a book while the exchange is running.
    ///
    /// Returns `None` if the symbol is unknown, if the shard has no book
    /// for it, or if the exchange is (or gets) stopped before the closure
    /// ran. It never blocks past `stop()`.
    ///
    /// The closure runs on the matching thread: keep it short. `with_book`
    /// must not be called from a trade callback (that would wait on the
    /// very worker it is running on). If the closure panics the call
    /// returns `None` and the worker carries on — in unwinding builds; with
    /// `panic = "abort"` (this crate's release profile) a panic aborts the
    /// process as usual.
    pub fn with_book<R, F>(&self, symbol_id: i32, f: F) -> Option<R>
    where
        F: FnOnce(&OrderBook) -> R + Send + 'static,
        R: Send + 'static,
    {
        if self.stopped.load(Ordering::SeqCst) {
            return None;
        }
        let shard_id = self.shard_id_for_symbol(symbol_id)?;
        let shard = &self.shards[shard_id];

        let request_id = self.next_query_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel::<Option<R>>();
        let job: BookQuery = Box::new(move |book| {
            let _ = tx.send(book.map(f));
        });
        lock_pending(shard).insert(request_id, job);

        // Per-thread ordering: this thread's batched commands for the
        // shard go in first, then the query.
        let cmd = Command::Query {
            request_id,
            symbol_id,
        };
        // No lock is held across the flush, the push or the wait below:
        // the symbol table was only read-locked inside
        // `shard_id_for_symbol`, and the pending map is locked just for
        // each insert/remove.
        if !self.flush_local_shard(shard_id) || !self.push_unless_stopped(shard_id, cmd) {
            let withdrawn = lock_pending(shard).remove(&request_id);
            drop(withdrawn);
            return None;
        }

        loop {
            match rx.recv_timeout(QUERY_POLL) {
                Ok(result) => return result,
                // The worker dropped the job without running it (it
                // exited on Stop).
                Err(RecvTimeoutError::Disconnected) => return None,
                Err(RecvTimeoutError::Timeout) => {
                    // Still waiting. If the exchange was stopped and the
                    // worker has not picked the job up, withdraw it; the
                    // Query command may be sitting behind the Stop and
                    // would never be served. If the worker already took
                    // it, keep waiting for the reply (or the disconnect).
                    if self.stopped.load(Ordering::SeqCst) {
                        let withdrawn = lock_pending(shard).remove(&request_id);
                        if withdrawn.is_some() {
                            return None;
                        }
                    }
                }
            }
        }
    }

    /// Flush this thread's pending batch for one shard. Returns false if
    /// the exchange was stopped while waiting for queue space.
    fn flush_local_shard(&self, shard_id: usize) -> bool {
        LOCAL_BATCHES.with(|b| {
            let mut b = b.borrow_mut();
            let Some(batch) = b.get_mut(shard_id) else {
                return true;
            };
            if batch.is_empty() {
                return true;
            }
            while !self.shards[shard_id].queue.push_batch(batch) {
                if self.stopped.load(Ordering::SeqCst) {
                    return false;
                }
                thread::yield_now();
            }
            batch.clear();
            true
        })
    }

    /// Blocking single-command push that gives up once the exchange is
    /// stopped (no worker is left to make room).
    fn push_unless_stopped(&self, shard_id: usize, cmd: Command) -> bool {
        while !self.shards[shard_id].queue.push(cmd) {
            if self.stopped.load(Ordering::SeqCst) {
                return false;
            }
            thread::yield_now();
        }
        true
    }

    pub fn set_trade_callback(&self, cb: TradeCallback) {
        *self.on_trade.write().unwrap() = Some(cb);
    }

    pub fn get_symbol_name(&self, symbol_id: i32) -> String {
        let reg = self.symbols.read().unwrap();
        if symbol_id >= 0 && (symbol_id as usize) < reg.id_to_name.len() {
            reg.id_to_name[symbol_id as usize].clone()
        } else {
            "UNKNOWN".to_string()
        }
    }

    pub fn shard_id_for_symbol(&self, symbol_id: i32) -> Option<usize> {
        let reg = self.symbols.read().unwrap();
        if symbol_id >= 0 && (symbol_id as usize) < reg.id_to_shard.len() {
            Some(reg.id_to_shard[symbol_id as usize])
        } else {
            None
        }
    }

    /// Direct read-only handle to an order book, available only AFTER
    /// `stop()` has returned (all workers joined). While the exchange is
    /// running this returns `None`: the books belong to the worker threads
    /// and live reads must go through `with_book`.
    pub fn get_order_book(&self, symbol_id: i32) -> Option<&OrderBook> {
        if !self.joined.load(Ordering::SeqCst) {
            return None;
        }
        let shard_id = self.shard_id_for_symbol(symbol_id)?;
        let shard = &self.shards[shard_id];
        // SAFETY: `joined` is set only after every worker thread has been
        // joined, so no thread holds or will ever create a mutable
        // reference to `books` again; shared references are fine.
        let books = unsafe { &*shard.books.get() };
        if symbol_id < 0 {
            return None;
        }
        let idx = symbol_id as usize;
        if idx >= books.len() {
            return None;
        }
        books[idx].as_deref()
    }

    /// Print the number of resting orders in one book. While the exchange
    /// is running the count is taken on the shard's worker thread via
    /// `with_book`; after `stop()` the book is read directly.
    pub fn print_order_book(&self, symbol_id: i32) {
        fn resting_orders(book: &OrderBook) -> usize {
            let levels = book.bids().iter().chain(book.asks().iter());
            levels.map(|level| level.active_count as usize).sum()
        }
        let count = if self.joined.load(Ordering::SeqCst) {
            self.get_order_book(symbol_id).map(resting_orders)
        } else {
            self.with_book(symbol_id, resting_orders)
        };
        match count {
            Some(count) => {
                println!(
                    "Symbol ID: {symbol_id} ({})",
                    self.get_symbol_name(symbol_id)
                );
                println!("OrderBook Active Orders: {count}");
            }
            None => println!("OrderBook for Symbol ID {symbol_id} not found."),
        }
    }

    pub fn print_all_order_books(&self) {
        let reg = self.symbols.read().unwrap();
        let count = reg.id_to_name.len();
        drop(reg);
        for sid in 0..count {
            self.print_order_book(sid as i32);
        }
    }

    pub fn pin_thread(_core_id: i32) {
        // Best-effort no-op. C++ does the same on macOS (thread_policy_set
        // is not honored on Apple Silicon). Linux pinning would require
        // libc; we keep this port stdlib-only.
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        self.stop();
    }
}

fn worker_loop(shard_id: usize, shard: Arc<Shard>) {
    Exchange::pin_thread(shard_id as i32);

    const BATCH_SIZE: usize = 256;
    let mut cmd_buffer: Vec<Command> = vec![Command::Stop; BATCH_SIZE];

    loop {
        let count = shard.queue.pop_batch(&mut cmd_buffer[..]);
        if count == 0 {
            thread::yield_now();
            continue;
        }

        // SAFETY: This worker thread is the unique writer of `books` and
        // `trade_buffer` for this shard.
        let books: &mut Vec<Option<Box<OrderBook>>> = unsafe { &mut *shard.books.get() };
        let trade_buffer: &mut Vec<Trade> = unsafe { &mut *shard.trade_buffer.get() };

        let mut should_exit = false;

        for &cmd in cmd_buffer.iter().take(count) {
            match cmd {
                Command::Stop => {
                    if !trade_buffer.is_empty() {
                        if let Some(cb) = shard.on_trade.read().unwrap().as_ref() {
                            cb(trade_buffer);
                        }
                        trade_buffer.clear();
                    }
                    should_exit = true;
                    break;
                }
                Command::Register { symbol_id } => {
                    let idx = symbol_id as usize;
                    if books.len() <= idx {
                        books.resize_with(idx + 1, || None);
                    }
                    if books[idx].is_none() {
                        books[idx] = Some(Box::new(OrderBook::new()));
                    }
                }
                Command::Add(mut order) => {
                    let idx = order.symbol_id;
                    if idx < 0 || (idx as usize) >= books.len() {
                        continue;
                    }
                    let book_opt = &mut books[idx as usize];
                    if let Some(book) = book_opt.as_deref_mut() {
                        // Outcome dropped here — the demo shell has no
                        // reject path.
                        let _ = shard
                            .matching_strategy
                            .r#match(book, &mut order, trade_buffer);
                    }
                }
                Command::Cancel {
                    order_id,
                    account_id,
                    symbol_id,
                } => {
                    let idx = symbol_id;
                    if idx < 0 || (idx as usize) >= books.len() {
                        continue;
                    }
                    let book_opt = &mut books[idx as usize];
                    if let Some(book) = book_opt.as_deref_mut() {
                        let _ = book.cancel_order(account_id, order_id);
                    }
                }
                Command::Reset => {
                    for book_opt in books.iter_mut() {
                        if let Some(book) = book_opt.as_deref_mut() {
                            book.reset();
                        }
                    }
                }
                Command::Query {
                    request_id,
                    symbol_id,
                } => {
                    // Take the job out first so the map lock is not held
                    // while it runs. A missing job means the caller
                    // withdrew it (exchange stopping).
                    let job = lock_pending(&shard).remove(&request_id);
                    if let Some(job) = job {
                        let book = if symbol_id >= 0 {
                            books.get(symbol_id as usize).and_then(|b| b.as_deref())
                        } else {
                            None
                        };
                        // The job only gets `&OrderBook`, so a panic in it
                        // cannot leave the book half-updated. Contain it
                        // (in unwinding builds) rather than lose the
                        // matching thread: the job is dropped, its caller
                        // sees `None`.
                        let _ = panic::catch_unwind(AssertUnwindSafe(|| job(book)));
                    }
                }
            }
        }

        if !trade_buffer.is_empty() {
            if let Some(cb) = shard.on_trade.read().unwrap().as_ref() {
                cb(trade_buffer);
            }
            trade_buffer.clear();
        }

        if should_exit {
            // Drop any queries that will never be served so their callers
            // wake up (their reply channel disconnects) instead of waiting.
            // Take them out first: nothing is dropped under the map lock.
            let orphaned = std::mem::take(&mut *lock_pending(&shard));
            drop(orphaned);
            return;
        }
    }
}
