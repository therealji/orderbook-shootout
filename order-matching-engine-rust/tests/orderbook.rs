use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use matching_engine::{Exchange, Order, OrderBook, OrderSide, OrderType, Price, Trade};

struct TradeSink {
    trades: Mutex<Vec<Trade>>,
    cv: Condvar,
}

impl TradeSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            trades: Mutex::new(Vec::new()),
            cv: Condvar::new(),
        })
    }
    fn wait_for(&self, count: usize, timeout: Duration) -> Vec<Trade> {
        let mut g = self.trades.lock().unwrap();
        let deadline = std::time::Instant::now() + timeout;
        while g.len() < count {
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            let (next_g, _) = self.cv.wait_timeout(g, deadline - now).unwrap();
            g = next_g;
        }
        g.clone()
    }
    fn clear(&self) {
        self.trades.lock().unwrap().clear();
    }
}

fn make_engine_with_sink(num_workers: usize) -> (Arc<Exchange>, Arc<TradeSink>) {
    let engine = Exchange::new(num_workers);
    let sink = TradeSink::new();
    let sink_cb = sink.clone();
    engine.set_trade_callback(Arc::new(move |trades| {
        let mut g = sink_cb.trades.lock().unwrap();
        g.extend_from_slice(trades);
        sink_cb.cv.notify_all();
    }));
    (engine, sink)
}

fn count_active_orders_at(book: &OrderBook, price: Price, side: OrderSide) -> i32 {
    let level = book.level(price, side);
    let mut count = 0;
    for o in &level.orders {
        if o.active {
            count += 1;
        }
    }
    count
}

fn get_first_active(book: &OrderBook, price: Price, side: OrderSide) -> Option<&Order> {
    let level = book.level(price, side);
    level.orders.iter().find(|o| o.active)
}

fn wait_for_trades(engine: &Exchange, sink: &TradeSink, count: usize) -> Vec<Trade> {
    engine.flush();
    sink.wait_for(count, Duration::from_millis(200))
}

fn wait_for_processing(engine: &Exchange) {
    engine.flush();
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn add_order() {
    let (engine, _sink) = make_engine_with_sink(0);
    let sym_id = engine.register_symbol("TEST", -1);
    engine.submit_order(
        Order::new(1, 1, sym_id, OrderSide::Sell, OrderType::Limit, 10000, 10),
        -1,
    );

    engine.stop();

    let book = engine.get_order_book(sym_id).expect("book exists");
    assert_eq!(count_active_orders_at(book, 10000, OrderSide::Sell), 1);
    let node = get_first_active(book, 10000, OrderSide::Sell).expect("order present");
    assert_eq!(node.quantity, 10);
}

#[test]
fn match_full() {
    let (engine, sink) = make_engine_with_sink(0);
    let sym_id = engine.register_symbol("TEST", -1);
    engine.submit_order(
        Order::new(1, 1, sym_id, OrderSide::Sell, OrderType::Limit, 10000, 10),
        -1,
    );
    engine.submit_order(
        Order::new(2, 2, sym_id, OrderSide::Buy, OrderType::Limit, 10000, 10),
        -1,
    );

    let trades = wait_for_trades(&engine, &sink, 1);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 10);

    engine.stop();
    let book = engine.get_order_book(sym_id).expect("book exists");
    assert_eq!(count_active_orders_at(book, 10000, OrderSide::Sell), 0);
    assert_eq!(count_active_orders_at(book, 10000, OrderSide::Buy), 0);
}

#[test]
fn match_partial() {
    let (engine, sink) = make_engine_with_sink(0);
    let sym_id = engine.register_symbol("TEST", -1);
    engine.submit_order(
        Order::new(1, 1, sym_id, OrderSide::Sell, OrderType::Limit, 10000, 20),
        -1,
    );
    engine.submit_order(
        Order::new(2, 2, sym_id, OrderSide::Buy, OrderType::Limit, 10000, 10),
        -1,
    );

    let trades = wait_for_trades(&engine, &sink, 1);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 10);

    engine.stop();
    let book = engine.get_order_book(sym_id).expect("book exists");
    assert_eq!(count_active_orders_at(book, 10000, OrderSide::Sell), 1);
    let node = get_first_active(book, 10000, OrderSide::Sell).expect("order present");
    assert_eq!(node.quantity, 10);
    assert_eq!(node.id, 1);
}

#[test]
fn no_match() {
    let (engine, sink) = make_engine_with_sink(0);
    let sym_id = engine.register_symbol("TEST", -1);
    engine.submit_order(
        Order::new(1, 1, sym_id, OrderSide::Sell, OrderType::Limit, 10100, 10),
        -1,
    );
    engine.submit_order(
        Order::new(2, 2, sym_id, OrderSide::Buy, OrderType::Limit, 10000, 10),
        -1,
    );

    engine.flush();
    let trades = sink.wait_for(1, Duration::from_millis(50));
    assert!(trades.is_empty());

    engine.stop();
    let book = engine.get_order_book(sym_id).expect("book exists");
    assert_eq!(count_active_orders_at(book, 10100, OrderSide::Sell), 1);
    assert_eq!(count_active_orders_at(book, 10000, OrderSide::Buy), 1);
}

#[test]
fn cancel_order() {
    let (engine, sink) = make_engine_with_sink(0);
    let _ = &sink;
    let sym_id = engine.register_symbol("TEST", -1);
    engine.submit_order(
        Order::new(1, 1, sym_id, OrderSide::Sell, OrderType::Limit, 10000, 10),
        -1,
    );

    wait_for_processing(&engine);

    engine.cancel_order(sym_id, 1, 1);

    engine.stop();
    let book = engine.get_order_book(sym_id).expect("book exists");
    assert_eq!(count_active_orders_at(book, 10000, OrderSide::Sell), 0);
}

#[test]
fn market_order_full_fill() {
    let (engine, sink) = make_engine_with_sink(0);
    let sym_id = engine.register_symbol("TEST", -1);
    engine.submit_order(
        Order::new(1, 1, sym_id, OrderSide::Sell, OrderType::Limit, 10000, 10),
        -1,
    );

    wait_for_processing(&engine);
    sink.clear();

    engine.submit_order(
        Order::new(2, 2, sym_id, OrderSide::Buy, OrderType::Market, 0, 10),
        -1,
    );

    let trades = wait_for_trades(&engine, &sink, 1);
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 10);
    assert_eq!(trades[0].price, 10000);

    engine.stop();
}

#[test]
fn multi_asset_isolation() {
    let (engine, sink) = make_engine_with_sink(0);
    let aapl = engine.register_symbol("AAPL", -1);
    let goog = engine.register_symbol("GOOG", -1);

    engine.submit_order(
        Order::new(1, 1, aapl, OrderSide::Sell, OrderType::Limit, 15000, 100),
        -1,
    );
    engine.submit_order(
        Order::new(2, 2, goog, OrderSide::Buy, OrderType::Limit, 15000, 100),
        -1,
    );
    engine.submit_order(
        Order::new(3, 2, aapl, OrderSide::Buy, OrderType::Limit, 15000, 50),
        -1,
    );

    let trades = wait_for_trades(&engine, &sink, 1);

    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].quantity, 50);
    assert_eq!(trades[0].maker_order_id, 1);
    assert_eq!(trades[0].taker_order_id, 3);
    assert_eq!(trades[0].symbol_id, aapl);

    engine.stop();
}

#[test]
fn smart_sharding() {
    let engine = Exchange::new(2);

    let sym_a = engine.register_symbol("SYM_A", 0);
    let sym_b = engine.register_symbol("SYM_B", 1);

    engine.submit_order(
        Order::new(1, 1, sym_a, OrderSide::Buy, OrderType::Limit, 100, 10),
        -1,
    );
    engine.submit_order(
        Order::new(2, 2, sym_b, OrderSide::Buy, OrderType::Limit, 100, 10),
        -1,
    );

    engine.stop();

    let book_a = engine.get_order_book(sym_a);
    let book_b = engine.get_order_book(sym_b);

    assert!(book_a.is_some());
    assert!(book_b.is_some());
}
