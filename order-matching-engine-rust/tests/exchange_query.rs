//! Live-book reads: `Exchange::with_book` (a read-only closure run on the
//! owning shard's worker thread) and the TCP `GET_BOOK` command that is
//! built on it. Also covers the symbol-registration ordering guarantee and
//! the stop-only contract of `Exchange::get_order_book`.

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use matching_engine::{
    Exchange, Order, OrderBook, OrderSide, OrderType, Price, Quantity, TcpServer,
};

fn sell(id: u64, acct: u64, sym: i32, p: Price, q: Quantity) -> Order {
    Order::new(id, acct, sym, OrderSide::Sell, OrderType::Limit, p, q)
}
fn buy(id: u64, acct: u64, sym: i32, p: Price, q: Quantity) -> Order {
    Order::new(id, acct, sym, OrderSide::Buy, OrderType::Limit, p, q)
}

// ─── Exchange::with_book ────────────────────────────────────────────────

#[test]
fn with_book_runs_behind_everything_already_submitted() {
    let engine = Exchange::new(1);
    let sym = engine.register_symbol("Q", -1);

    // Queued behind the Register: the book already exists for the query,
    // even though nothing waited for the worker.
    assert_eq!(engine.with_book(sym, |b| b.active_order_count()), Some(0));

    // Three orders sitting in this thread's un-flushed batch: the query
    // flushes them first and therefore sees them.
    engine.submit_order(sell(1, 1, sym, 10_000, 10), -1);
    engine.submit_order(sell(2, 1, sym, 10_001, 20), -1);
    engine.submit_order(buy(3, 2, sym, 9_999, 30), -1);
    let seen = engine.with_book(sym, |b| {
        (
            b.active_order_count(),
            b.best_bid(),
            b.best_ask(),
            b.level_quantity(OrderSide::Sell, 10_001),
        )
    });
    assert_eq!(seen, Some((3, 9_999, 10_000, 20)));

    // A crossing order and a cancel, again without an explicit flush.
    engine.submit_order(buy(4, 2, sym, 10_000, 10), -1);
    engine.cancel_order(sym, 1, 2);
    let seen = engine.with_book(sym, |b| {
        (b.active_order_count(), b.best_bid(), b.best_ask())
    });
    assert_eq!(seen, Some((1, 9_999, -1)));

    engine.stop();
}

#[test]
fn with_book_unknown_symbol_is_none() {
    let engine = Exchange::new(2);
    let sym = engine.register_symbol("Q", -1);
    assert_eq!(engine.with_book(sym, |_| 7), Some(7));
    assert_eq!(engine.with_book(sym + 1, |_| 7), None);
    assert_eq!(engine.with_book(-1, |_| 7), None);
    assert_eq!(engine.with_book(i32::MAX, |_| 7), None);
    engine.stop();
}

#[test]
fn with_book_panicking_closure_does_not_take_the_worker_down() {
    let engine = Exchange::new(1);
    let sym = engine.register_symbol("Q", -1);
    engine.submit_order(sell(1, 1, sym, 10_000, 10), -1);

    // (Test binaries unwind; the panic message in the output is expected.)
    let out: Option<usize> = engine.with_book(sym, |_| panic!("query closure panicked on purpose"));
    assert_eq!(out, None);

    // The matching thread is still there and the book is intact.
    assert_eq!(engine.with_book(sym, |b| b.active_order_count()), Some(1));
    engine.submit_order(buy(2, 2, sym, 10_000, 10), -1);
    assert_eq!(engine.with_book(sym, |b| b.active_order_count()), Some(0));
    engine.stop();
}

#[test]
fn get_order_book_is_none_while_running_and_some_after_stop() {
    let engine = Exchange::new(1);
    let sym = engine.register_symbol("Q", -1);
    engine.submit_order(sell(1, 1, sym, 10_000, 10), -1);
    assert_eq!(engine.with_book(sym, |b| b.active_order_count()), Some(1));

    // Live: the book belongs to the worker thread, no direct handle.
    assert!(engine.get_order_book(sym).is_none());

    engine.stop();

    // Stopped: direct reads are allowed, worker-thread queries are not.
    let book = engine
        .get_order_book(sym)
        .expect("book readable after stop");
    assert_eq!(book.active_order_count(), 1);
    assert_eq!(book.best_ask(), 10_000);
    assert_eq!(engine.with_book(sym, |b| b.active_order_count()), None);
    assert!(engine.get_order_book(sym + 1).is_none());
}

#[test]
fn with_book_never_hangs_across_stop() {
    let engine = Exchange::new(1);
    let sym = engine.register_symbol("Q", -1);
    assert_eq!(engine.with_book(sym, |_| ()), Some(()));

    let (done_tx, done_rx) = mpsc::channel::<u64>();
    let readers = 4;
    for _ in 0..readers {
        let engine = engine.clone();
        let done_tx = done_tx.clone();
        thread::spawn(move || {
            let mut served = 0u64;
            // Query until the exchange stops answering.
            while engine.with_book(sym, |b| b.active_order_count()).is_some() {
                served += 1;
            }
            let _ = done_tx.send(served);
        });
    }
    thread::sleep(Duration::from_millis(50));
    engine.stop();

    let mut total = 0;
    for _ in 0..readers {
        total += done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("a with_book caller is still blocked after stop()");
    }
    assert!(total > 0, "no query was served before stop()");
    // And it stays non-blocking afterwards.
    assert_eq!(engine.with_book(sym, |_| ()), None);
}

/// Walk one ask level and check every structural invariant a reader can
/// rely on at a command boundary. Returns the number of resting orders.
fn check_ask_level(book: &OrderBook, price: Price) -> Result<usize, String> {
    let level = book.level(price, OrderSide::Sell);
    let mut count = 0usize;
    let mut prev = -1i32;
    let mut slot = level.head_slot;
    while slot >= 0 {
        let Some(o) = level.orders.get(slot as usize) else {
            return Err(format!(
                "slot {slot} out of bounds ({})",
                level.orders.len()
            ));
        };
        if !o.active || o.price != price || o.quantity != 1 || o.prev != prev {
            return Err(format!(
                "bad order in slot {slot}: active={} price={} qty={} prev={} (expected prev {prev})",
                o.active, o.price, o.quantity, o.prev
            ));
        }
        count += 1;
        if count > level.orders.len() {
            return Err("cycle in the level's active list".to_string());
        }
        prev = slot;
        slot = o.next;
    }
    if level.tail_slot != prev {
        return Err(format!(
            "tail_slot {} != last walked {prev}",
            level.tail_slot
        ));
    }
    if level.active_count as usize != count {
        return Err(format!(
            "active_count {} != walked {count}",
            level.active_count
        ));
    }
    if book.active_order_count() != count {
        return Err(format!(
            "id map says {} live, level holds {count}",
            book.active_order_count()
        ));
    }
    if book.level_quantity(OrderSide::Sell, price) as usize != count {
        return Err("level_quantity disagrees with the walk".to_string());
    }
    let expected_best = if count > 0 { price } else { -1 };
    if book.best_ask() != expected_best || book.ask_mask().test(price as usize) != (count > 0) {
        return Err(format!(
            "best_ask {} / mask bit {} inconsistent with {count} resting",
            book.best_ask(),
            book.ask_mask().test(price as usize)
        ));
    }
    Ok(count)
}

#[test]
fn concurrent_queries_see_consistent_book_during_deep_sweeps() {
    const PRICE: Price = 10_000;
    const DEPTH: u64 = 2_000;
    const ROUNDS: u64 = 300;

    let engine = Exchange::new(1);
    let sym = engine.register_symbol("DEEP", -1);
    let trades = Arc::new(AtomicU64::new(0));
    {
        let trades = trades.clone();
        engine.set_trade_callback(Arc::new(move |t| {
            trades.fetch_add(t.len() as u64, Ordering::Relaxed);
        }));
    }

    let writer_done = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..2 {
        let engine = engine.clone();
        let writer_done = writer_done.clone();
        readers.push(thread::spawn(move || {
            let (mut queries, mut saw_empty, mut saw_full, mut saw_partial) =
                (0u64, 0u64, 0u64, 0u64);
            while !writer_done.load(Ordering::Acquire) {
                let count = engine
                    .with_book(sym, |b| check_ask_level(b, PRICE))
                    .expect("query must be served while the exchange runs")
                    .expect("book must be internally consistent");
                assert!(count as u64 <= DEPTH);
                queries += 1;
                match count as u64 {
                    0 => saw_empty += 1,
                    DEPTH => saw_full += 1,
                    _ => saw_partial += 1,
                }
            }
            (queries, saw_empty, saw_full, saw_partial)
        }));
    }

    // Writer: build a deep level order by order, then take it out with a
    // single aggressor, over and over. Its own query at the end of each
    // round is a sync point (it is queued behind the whole round), which
    // also keeps the backlog short so the readers' queries land in the
    // middle of the flow rather than behind it.
    let mut next_id = 1u64;
    for round in 0..ROUNDS {
        for _ in 0..DEPTH {
            engine.submit_order(sell(next_id, 1, sym, PRICE, 1), -1);
            next_id += 1;
        }
        engine.submit_order(buy(next_id, 2, sym, PRICE, DEPTH as Quantity), -1);
        next_id += 1;
        assert_eq!(
            engine.with_book(sym, |b| check_ask_level(b, PRICE)),
            Some(Ok(0)),
            "round {round}: level must be empty right after its sweep"
        );
    }
    writer_done.store(true, Ordering::Release);

    let mut total_queries = 0;
    for r in readers {
        let (queries, empty, full, partial) = r.join().expect("reader panicked");
        // Visible with `--nocapture`: how the queries interleaved.
        println!("reader: {queries} queries ({empty} empty, {full} full, {partial} partial)");
        total_queries += queries;
    }
    engine.stop();

    assert!(total_queries > 0, "readers never got a query through");
    assert_eq!(
        trades.load(Ordering::Relaxed),
        ROUNDS * DEPTH,
        "queries interleaved with the flow must not lose or duplicate work"
    );
    assert_eq!(engine.get_order_book(sym).unwrap().active_order_count(), 0);
}

// ─── Symbol registration ordering ───────────────────────────────────────

#[test]
fn registering_symbols_while_the_queue_is_full_does_not_deadlock() {
    // The worker's trade callback is slow and then reads the symbol table
    // (as the TCP server's broadcast does), while a producer that flushes
    // every single order keeps the shard's ring completely full. Creating
    // symbols at that moment has to wait for queue space, and the only
    // thread that can make room is the one that needs the table: the
    // table must not be locked while waiting.
    const NEW_SYMBOLS: usize = 12;
    const FLOOD_ORDERS: u64 = 200_000;

    let engine = Exchange::new(1);
    let busy = engine.register_symbol("BUSY", -1);

    let weak = Arc::downgrade(&engine);
    let callbacks = Arc::new(AtomicU64::new(0));
    {
        let callbacks = callbacks.clone();
        engine.set_trade_callback(Arc::new(move |trades| {
            thread::sleep(Duration::from_micros(500));
            if let (Some(engine), Some(first)) = (weak.upgrade(), trades.first()) {
                assert_eq!(engine.get_symbol_name(first.symbol_id), "BUSY");
            }
            callbacks.fetch_add(1, Ordering::Relaxed);
        }));
    }

    let flood = {
        let engine = engine.clone();
        thread::spawn(move || {
            for i in 0..FLOOD_ORDERS {
                let order = if i % 2 == 0 {
                    sell(i + 1, 1, busy, 10_000, 1)
                } else {
                    buy(i + 1, 2, busy, 10_000, 1)
                };
                engine.submit_order(order, -1);
                // One command per push, so the ring fills to the last slot
                // (256-command batches would always leave room for a
                // single Register).
                engine.flush();
            }
        })
    };
    // Let the backlog build up behind the slow callback.
    thread::sleep(Duration::from_millis(30));

    let (done_tx, done_rx) = mpsc::channel::<Vec<i32>>();
    {
        let engine = engine.clone();
        thread::spawn(move || {
            let ids: Vec<i32> = (0..NEW_SYMBOLS)
                .map(|i| engine.register_symbol(&format!("NEW-{i}"), -1))
                .collect();
            let _ = done_tx.send(ids);
        });
    }
    let ids = done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("register_symbol deadlocked against the trade callback");
    assert_eq!(ids, (1..=NEW_SYMBOLS as i32).collect::<Vec<_>>());

    flood.join().unwrap();
    // Every new symbol got its book, and the flood was fully matched.
    for &id in &ids {
        assert_eq!(engine.with_book(id, |b| b.active_order_count()), Some(0));
        assert_eq!(engine.get_symbol_name(id), format!("NEW-{}", id - 1));
    }
    assert_eq!(engine.with_book(busy, |b| b.active_order_count()), Some(0));
    assert!(callbacks.load(Ordering::Relaxed) > 0);
    engine.stop();
}

#[test]
fn concurrent_first_use_of_a_symbol_loses_no_order() {
    let threads = 8usize;
    for round in 0..20 {
        let engine = Exchange::new(1);
        let barrier = Arc::new(Barrier::new(threads));
        let mut handles = Vec::new();
        for t in 0..threads {
            let engine = engine.clone();
            let barrier = barrier.clone();
            handles.push(thread::spawn(move || {
                barrier.wait();
                // Every thread races to be the one that creates the symbol,
                // then immediately submits against whatever id it got.
                let sym = engine.register_symbol("RACE", -1);
                engine.submit_order(
                    sell((t + 1) as u64, (t + 1) as u64, sym, 1_000 + t as Price, 1),
                    -1,
                );
                engine.flush();
                sym
            }));
        }
        let ids: Vec<i32> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert!(ids.iter().all(|&id| id == ids[0]), "round {round}: {ids:?}");
        assert_eq!(
            engine.with_book(ids[0], |b| b.active_order_count()),
            Some(threads),
            "round {round}: an order overtook the symbol's Register"
        );
        engine.stop();
    }
}

// ─── TCP GET_BOOK ───────────────────────────────────────────────────────

struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Self {
            reader: BufReader::new(stream.try_clone().unwrap()),
            writer: stream,
        }
    }
    fn send(&mut self, text: &str) {
        self.writer.write_all(text.as_bytes()).expect("send");
    }
    fn line(&mut self) -> String {
        let mut s = String::new();
        let n = self.reader.read_line(&mut s).expect("server reply");
        assert!(n > 0, "server closed the connection");
        s.trim_end().to_string()
    }
    fn ask(&mut self, request: &str) -> String {
        self.send(request);
        self.line()
    }
}

fn start_server() -> (Arc<Exchange>, Arc<TcpServer>, u16) {
    // TcpServer takes a fixed port: grab a free one from the OS first.
    for _ in 0..20 {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let engine = Exchange::new(1);
        let server = TcpServer::new(engine.clone(), port);
        if server.start().is_ok() {
            return (engine, server, port);
        }
        engine.stop();
    }
    panic!("could not find a free port for the test server");
}

/// `(price, quantity)` rows of one side of a book reply.
type Rows = Vec<(i64, u64)>;

/// Split a `BOOK <sym> BIDS … ASKS …` line into its (price, qty) rows.
fn parse_book(line: &str, symbol: &str) -> (Rows, Rows) {
    let rest = line
        .strip_prefix(&format!("BOOK {symbol} BIDS"))
        .unwrap_or_else(|| panic!("not a book line for {symbol}: {line:?}"));
    let (bids, asks) = rest
        .split_once(" ASKS")
        .unwrap_or_else(|| panic!("no ASKS marker: {line:?}"));
    let rows = |text: &str| -> Rows {
        let nums: Vec<&str> = text.split_whitespace().collect();
        assert!(nums.len().is_multiple_of(2), "odd fields: {line:?}");
        nums.chunks(2)
            .map(|c| (c[0].parse().unwrap(), c[1].parse().unwrap()))
            .collect()
    };
    (rows(bids), rows(asks))
}

#[test]
fn tcp_get_book_new_symbol_and_wire_format() {
    let (engine, server, port) = start_server();
    let mut c = Client::connect(port);

    // Never-seen symbol: registered on the spot, empty book line.
    assert_eq!(c.ask("GET_BOOK FRESH\n"), "BOOK FRESH BIDS ASKS");
    assert_eq!(c.ask("GET_BOOK FRESH\n"), "BOOK FRESH BIDS ASKS");

    // First order on a new symbol and the query in one write: the query
    // is ordered behind the order.
    c.send("BUY F2 10 50000\nGET_BOOK F2\n");
    assert!(c.line().starts_with("ORDER_ACCEPTED_ASYNC "));
    assert_eq!(c.line(), "BOOK F2 BIDS 50000 10 ASKS");
    c.send("SELL F2 5 51000\nGET_BOOK F2\n");
    assert!(c.line().starts_with("ORDER_ACCEPTED_ASYNC "));
    assert_eq!(c.line(), "BOOK F2 BIDS 50000 10 ASKS 51000 5");

    // One row per resting order, FIFO within a price; bids best-first
    // (descending), asks best-first (ascending).
    c.send("BUY ROWS 1 500\nBUY ROWS 2 500\nBUY ROWS 3 501\nSELL ROWS 4 600\nSELL ROWS 5 599\nSELL ROWS 6 600\n");
    for _ in 0..6 {
        assert!(c.line().starts_with("ORDER_ACCEPTED_ASYNC "));
    }
    assert_eq!(
        c.ask("GET_BOOK ROWS\n"),
        "BOOK ROWS BIDS 501 3 500 1 500 2 ASKS 599 5 600 4 600 6"
    );

    // A cancel and a fill are both visible to the very next query.
    let ack = c.ask("BUY ROWS 9 400\n");
    let cancel_id = ack.rsplit(' ').next().unwrap().to_string();
    c.send(&format!(
        "CANCEL ROWS {cancel_id}\nBUY ROWS 5 599 77\nGET_BOOK ROWS\n"
    ));
    assert_eq!(c.line(), "CANCEL_REQUEST_SENT");
    assert!(c.line().starts_with("ORDER_ACCEPTED_ASYNC "));
    assert_eq!(
        c.line(),
        "BOOK ROWS BIDS 501 3 500 1 500 2 ASKS 600 4 600 6"
    );

    // Depth is capped at the best 20 levels per side.
    let mut batch = String::new();
    for i in 0..25 {
        batch.push_str(&format!("BUY DEPTH 1 {}\n", 1_000 + i * 7));
        batch.push_str(&format!("SELL DEPTH 2 {}\n", 2_000 + i * 7));
    }
    c.send(&batch);
    for _ in 0..50 {
        assert!(c.line().starts_with("ORDER_ACCEPTED_ASYNC "));
    }
    let (bids, asks) = parse_book(&c.ask("GET_BOOK DEPTH\n"), "DEPTH");
    let want_bids: Rows = (5..25).rev().map(|i| (1_000 + i * 7, 1)).collect();
    let want_asks: Rows = (0..20).map(|i| (2_000 + i * 7, 2)).collect();
    assert_eq!(bids, want_bids);
    assert_eq!(asks, want_asks);

    // Once the exchange is stopped there is no worker to ask.
    engine.stop();
    assert_eq!(c.ask("GET_BOOK F2\n"), "ERROR_NO_BOOK");
    assert_eq!(c.ask("GET_BOOK NEVER_SEEN\n"), "ERROR_NO_BOOK");
    server.stop();
}

#[test]
fn tcp_get_book_concurrent_with_deep_sweep_is_never_torn() {
    const DEPTH: usize = 2_000;
    const ROUNDS: usize = 25;

    let (engine, server, port) = start_server();
    let mut maker = Client::connect(port);
    let mut viewer = Client::connect(port);

    let populate: String = "SELL RACE 1 100 1\n".repeat(DEPTH);
    let sweep = format!("BUY RACE {DEPTH} 100 2\n");
    let (mut full, mut empty) = (0, 0);

    for round in 0..ROUNDS {
        // Build one deep level (account 1) and wait for every ack.
        maker.send(&populate);
        for _ in 0..DEPTH {
            assert!(maker.line().starts_with("ORDER_ACCEPTED_ASYNC "));
        }
        let (bids, asks) = parse_book(&viewer.ask("GET_BOOK RACE\n"), "RACE");
        assert!(bids.is_empty());
        assert_eq!(asks.len(), DEPTH, "round {round}: level not fully built");

        // Race a book request against the single order that empties the
        // level; vary which one is written first and by how much.
        if round % 2 == 0 {
            viewer.send("GET_BOOK RACE\n");
            thread::sleep(Duration::from_micros(50 * (round as u64 % 7)));
            maker.send(&sweep);
        } else {
            maker.send(&sweep);
            thread::sleep(Duration::from_micros(20 * (round as u64 % 5)));
            viewer.send("GET_BOOK RACE\n");
        }
        assert!(maker.line().starts_with("ORDER_ACCEPTED_ASYNC "));
        let (bids, asks) = parse_book(&viewer.line(), "RACE");

        // The sweep is one command: a snapshot is from before or after it,
        // never from the middle.
        assert!(bids.is_empty(), "round {round}");
        assert!(asks.iter().all(|&row| row == (100, 1)), "round {round}");
        match asks.len() {
            0 => empty += 1,
            DEPTH => full += 1,
            n => panic!("round {round}: torn snapshot with {n} of {DEPTH} rows"),
        }

        // After the maker's ack the level is gone for everybody.
        assert_eq!(viewer.ask("GET_BOOK RACE\n"), "BOOK RACE BIDS ASKS");
    }
    assert_eq!(full + empty, ROUNDS);

    engine.stop();
    server.stop();
}
