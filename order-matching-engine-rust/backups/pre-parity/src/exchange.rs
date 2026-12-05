use std::cell::{RefCell, UnsafeCell};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::matching::StandardMatchingStrategy;
use crate::order::{Order, OrderId, Trade};
use crate::orderbook::OrderBook;
use crate::ringbuf::RingBuffer;

pub const PRODUCER_BATCH_SIZE: usize = 256;
pub const RING_BUFFER_CAPACITY: usize = 65_536;

pub type TradeCallback = Arc<dyn Fn(&[Trade]) + Send + Sync>;

#[derive(Copy, Clone)]
#[repr(C)]
pub enum Command {
    Add(Order),
    Cancel { order_id: OrderId, symbol_id: i32 },
    Register { symbol_id: i32 },
    Stop,
    Reset,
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
}

// SAFETY:
// - `books` is mutated only by this shard's worker thread, or by the main
//   thread after `Exchange::stop()` has joined the worker.
// - `trade_buffer` likewise.
// - `queue` and `on_trade` are individually thread-safe.
unsafe impl Send for Shard {}
unsafe impl Sync for Shard {}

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
    stopped: AtomicBool,
}

thread_local! {
    static LOCAL_BATCHES: RefCell<Vec<Vec<Command>>> = const { RefCell::new(Vec::new()) };
}

impl Exchange {
    pub fn new(num_workers: usize) -> Arc<Self> {
        let mut nw = num_workers;
        if nw == 0 {
            nw = thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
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
            stopped: AtomicBool::new(false),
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

    pub fn register_symbol(&self, symbol: &str, shard_id: i32) -> i32 {
        // Reserve symbol_id under a single critical section.
        let (sym_id, target_shard) = {
            let mut reg = self.symbols.write().unwrap();
            if let Some(&existing) = reg.name_to_id.get(symbol) {
                return existing;
            }
            let id = reg.id_to_name.len() as i32;
            reg.name_to_id.insert(symbol.to_string(), id);
            reg.id_to_name.push(symbol.to_string());
            let target = if shard_id < 0 || (shard_id as usize) >= self.shards.len() {
                (id as usize) % self.shards.len()
            } else {
                shard_id as usize
            };
            reg.id_to_shard.push(target);
            (id, target)
        };

        // Send a Register command so the worker thread creates the book.
        let cmd = Command::Register { symbol_id: sym_id };
        self.shards[target_shard].queue.push_block(cmd);
        sym_id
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
                b.resize_with(self.shards.len(), || Vec::with_capacity(PRODUCER_BATCH_SIZE));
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

    pub fn cancel_order(&self, symbol_id: i32, order_id: OrderId) {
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
            symbol_id,
        };
        LOCAL_BATCHES.with(|b| {
            let mut b = b.borrow_mut();
            if b.len() != self.shards.len() {
                b.resize_with(self.shards.len(), || Vec::with_capacity(PRODUCER_BATCH_SIZE));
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

    /// Get a read-only handle to an order book. SAFETY: caller must ensure no
    /// worker thread is mutating this book (i.e., call after `stop()` or
    /// `drain()`).
    pub fn get_order_book(&self, symbol_id: i32) -> Option<&OrderBook> {
        let shard_id = self.shard_id_for_symbol(symbol_id)?;
        let shard = &self.shards[shard_id];
        // SAFETY: see method-level note.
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

    pub fn print_order_book(&self, symbol_id: i32) {
        if let Some(book) = self.get_order_book(symbol_id) {
            println!(
                "Symbol ID: {symbol_id} ({})",
                self.get_symbol_name(symbol_id)
            );
            book.print_book();
        } else {
            println!("OrderBook for Symbol ID {symbol_id} not found.");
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
                        shard
                            .matching_strategy
                            .r#match(book, &mut order, trade_buffer);
                    }
                }
                Command::Cancel {
                    order_id,
                    symbol_id,
                } => {
                    let idx = symbol_id;
                    if idx < 0 || (idx as usize) >= books.len() {
                        continue;
                    }
                    let book_opt = &mut books[idx as usize];
                    if let Some(book) = book_opt.as_deref_mut() {
                        book.cancel_order(order_id);
                    }
                }
                Command::Reset => {
                    for book_opt in books.iter_mut() {
                        if let Some(book) = book_opt.as_deref_mut() {
                            book.reset();
                        }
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
            return;
        }
    }
}
