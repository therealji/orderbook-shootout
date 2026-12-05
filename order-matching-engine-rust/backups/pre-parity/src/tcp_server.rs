use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::exchange::Exchange;
use crate::order::{Order, OrderSide, OrderType, Price, Quantity, Trade};
use crate::orderbook::MAX_PRICE;

type SubscriberWriter = Arc<Mutex<TcpStream>>;

struct SubscriberRegistry {
    by_symbol: HashMap<String, Vec<(u64, SubscriberWriter)>>,
}

pub struct TcpServer {
    exchange: Arc<Exchange>,
    port: u16,
    running: Arc<AtomicBool>,
    subscribers: Arc<Mutex<SubscriberRegistry>>,
    next_order_id: Arc<AtomicU64>,
    next_client_id: Arc<AtomicU64>,
}

impl TcpServer {
    pub fn new(exchange: Arc<Exchange>, port: u16) -> Arc<Self> {
        let server = Arc::new(Self {
            exchange: exchange.clone(),
            port,
            running: Arc::new(AtomicBool::new(false)),
            subscribers: Arc::new(Mutex::new(SubscriberRegistry {
                by_symbol: HashMap::new(),
            })),
            next_order_id: Arc::new(AtomicU64::new(1)),
            next_client_id: Arc::new(AtomicU64::new(1)),
        });

        // Wire trade callback to broadcast to subscribers.
        let exchange_ref = exchange.clone();
        let subscribers_ref = server.subscribers.clone();
        exchange.set_trade_callback(Arc::new(move |trades: &[Trade]| {
            broadcast_trades(&exchange_ref, &subscribers_ref, trades);
        }));

        server
    }

    pub fn start(self: &Arc<Self>) -> std::io::Result<()> {
        let addr = format!("0.0.0.0:{}", self.port);
        let listener = TcpListener::bind(&addr)?;
        self.running.store(true, Ordering::SeqCst);
        println!("Server started on port {}", self.port);

        let server = self.clone();
        thread::spawn(move || {
            for incoming in listener.incoming() {
                if !server.running.load(Ordering::SeqCst) {
                    break;
                }
                match incoming {
                    Ok(stream) => {
                        if let Ok(peer) = stream.peer_addr() {
                            println!("New connection from {peer}");
                        }
                        let server_for_client = server.clone();
                        thread::spawn(move || {
                            server_for_client.handle_client(stream);
                        });
                    }
                    Err(e) => {
                        if server.running.load(Ordering::SeqCst) {
                            eprintln!("Error accepting connection: {e}");
                        }
                    }
                }
            }
        });
        Ok(())
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
    }

    fn handle_client(&self, stream: TcpStream) {
        let client_id = self.next_client_id.fetch_add(1, Ordering::SeqCst);
        let writer = Arc::new(Mutex::new(
            stream.try_clone().expect("failed to clone TcpStream"),
        ));
        let reader = BufReader::new(stream);

        for line in reader.lines() {
            let request = match line {
                Ok(l) => l,
                Err(_) => break,
            };
            if request.is_empty() {
                continue;
            }
            let response = self.process_request(client_id, &writer, &request);
            if let Ok(mut w) = writer.lock()
                && w.write_all(response.as_bytes()).is_err()
            {
                break;
            }
        }

        // Cleanup: flush pending orders and unsubscribe.
        self.exchange.flush();
        self.remove_subscriber(client_id);
    }

    fn process_request(
        &self,
        client_id: u64,
        writer: &SubscriberWriter,
        request: &str,
    ) -> String {
        let mut tokens = request.split_whitespace();
        let command = match tokens.next() {
            Some(c) => c,
            None => return "UNKNOWN_COMMAND\n".to_string(),
        };

        match command {
            "BUY" | "SELL" => {
                let symbol = tokens.next().unwrap_or("");
                let quantity: Quantity = tokens.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let price: Price = tokens.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let client_order_id: u64 =
                    tokens.next().and_then(|s| s.parse().ok()).unwrap_or(0);

                let side = if command == "BUY" {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                };
                let id = self.next_order_id.fetch_add(1, Ordering::SeqCst);
                let symbol_id = self.exchange.register_symbol(symbol, -1);
                let order = Order::new(
                    id,
                    client_order_id,
                    symbol_id,
                    side,
                    OrderType::Limit,
                    price,
                    quantity,
                );
                self.exchange.submit_order(order, -1);
                // Flush immediately so single-order TCP submits are not lost.
                self.exchange.flush();
                format!("ORDER_ACCEPTED_ASYNC {id}\n")
            }
            "CANCEL" => {
                let symbol = tokens.next().unwrap_or("");
                let id: u64 = tokens.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                let symbol_id = self.exchange.register_symbol(symbol, -1);
                self.exchange.cancel_order(symbol_id, id);
                self.exchange.flush();
                "CANCEL_REQUEST_SENT\n".to_string()
            }
            "PRINT" => "PRINT_REQUESTED_CHECK_SERVER_LOGS\n".to_string(),
            "SUBSCRIBE" => {
                let symbol = tokens.next().unwrap_or("").to_string();
                {
                    let mut subs = self.subscribers.lock().unwrap();
                    let entry = subs.by_symbol.entry(symbol.clone()).or_default();
                    entry.push((client_id, writer.clone()));
                }
                format!("SUBSCRIBED {symbol}\n")
            }
            "GET_BOOK" => {
                let symbol = tokens.next().unwrap_or("").to_string();
                let symbol_id = self.exchange.register_symbol(&symbol, -1);
                // Drain to ensure book state reflects all submitted orders so far.
                self.exchange.drain();
                let book = self.exchange.get_order_book(symbol_id);
                let book = match book {
                    Some(b) => b,
                    None => return "ERROR_NO_BOOK\n".to_string(),
                };

                let mut response = String::new();
                response.push_str(&format!("BOOK {symbol} BIDS"));

                // Bids: descending from best_bid (walk the active linked list)
                let mut p: i64 = book.best_bid();
                let mut levels = 0;
                while p > 0 && levels < 20 {
                    if book.bid_mask().test(p as usize) {
                        let level = book.level(p, OrderSide::Buy);
                        if level.active_count > 0 {
                            let mut has_active = false;
                            let mut slot = level.head_slot;
                            while slot >= 0 {
                                let order = &level.orders[slot as usize];
                                if order.quantity > 0 {
                                    response
                                        .push_str(&format!(" {} {}", order.price, order.quantity));
                                    has_active = true;
                                }
                                slot = order.next;
                            }
                            if has_active {
                                levels += 1;
                            }
                        }
                    }
                    p -= 1;
                }

                response.push_str(" ASKS");
                p = book.best_ask();
                levels = 0;
                if p != -1 {
                    while (p as usize) < MAX_PRICE && levels < 20 {
                        if book.ask_mask().test(p as usize) {
                            let level = book.level(p, OrderSide::Sell);
                            if level.active_count > 0 {
                                let mut has_active = false;
                                let mut slot = level.head_slot;
                                while slot >= 0 {
                                    let order = &level.orders[slot as usize];
                                    if order.quantity > 0 {
                                        response.push_str(&format!(
                                            " {} {}",
                                            order.price, order.quantity
                                        ));
                                        has_active = true;
                                    }
                                    slot = order.next;
                                }
                                if has_active {
                                    levels += 1;
                                }
                            }
                        }
                        p += 1;
                    }
                }
                response.push('\n');
                response
            }
            _ => "UNKNOWN_COMMAND\n".to_string(),
        }
    }

    fn remove_subscriber(&self, client_id: u64) {
        let mut subs = self.subscribers.lock().unwrap();
        for v in subs.by_symbol.values_mut() {
            v.retain(|(id, _)| *id != client_id);
        }
    }
}

fn broadcast_trades(
    exchange: &Arc<Exchange>,
    subscribers: &Arc<Mutex<SubscriberRegistry>>,
    trades: &[Trade],
) {
    for trade in trades {
        let symbol = exchange.get_symbol_name(trade.symbol_id);
        let msg = format!("TRADE {} {} {}\n", symbol, trade.price, trade.quantity);

        // Snapshot writers under brief lock; write outside.
        let writers: Vec<SubscriberWriter> = {
            let subs = subscribers.lock().unwrap();
            match subs.by_symbol.get(&symbol) {
                Some(list) => list.iter().map(|(_, w)| w.clone()).collect(),
                None => Vec::new(),
            }
        };
        for w in writers {
            if let Ok(mut s) = w.lock() {
                let _ = s.write_all(msg.as_bytes());
            }
        }
    }
}
