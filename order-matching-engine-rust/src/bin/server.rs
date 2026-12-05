use std::thread;
use std::time::Duration;

use matching_engine::{Exchange, TcpServer};

fn main() {
    let engine = Exchange::new(0);
    let server = TcpServer::new(engine, 8080);
    println!("Starting Order Matching Engine Server...");
    if let Err(e) = server.start() {
        eprintln!("Failed to start server: {e}");
        std::process::exit(1);
    }
    loop {
        thread::sleep(Duration::from_secs(1));
    }
}
