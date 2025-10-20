/// Example: Hook-based Arbitrage Detection
/// 
/// This example shows how to use hooks for real-time arbitrage detection
/// with direct function calls for maximum performance.

use tentacle::{
    ExchangeType, UnifiedAdapter, OrderbookHookHandler,
    public_client::{
        bybit::exchange::BybitExchange,
        okx::exchange::OkxExchange,
        traits::Exchange,
    },
};
use std::sync::Arc;
use std::collections::HashMap;

/// Arbitrage detector using hooks for maximum performance
struct ArbitrageDetector {
    orderbooks: Arc<tokio::sync::Mutex<HashMap<String, tentacle::LocalOrderbook>>>,
    last_arbitrage_check: Arc<std::sync::Mutex<std::time::Instant>>,
}

impl ArbitrageDetector {
    fn new() -> Self {
        Self {
            orderbooks: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            last_arbitrage_check: Arc::new(std::sync::Mutex::new(std::time::Instant::now())),
        }
    }
    
    async fn check_arbitrage(&self) {
        let orderbooks = self.orderbooks.lock().await;
        let mut best_bids: Vec<(ExchangeType, f64, f64)> = Vec::new();
        let mut best_asks: Vec<(ExchangeType, f64, f64)> = Vec::new();
        
        // Collect best prices from all exchanges
        for (symbol, orderbook) in orderbooks.iter() {
            if let (Some((bid_price, bid_size)), Some((ask_price, ask_size))) = 
                (orderbook.get_best_bid(), orderbook.get_best_ask()) {
                best_bids.push((orderbook.exchange_type, bid_price, bid_size));
                best_asks.push((orderbook.exchange_type, ask_price, ask_size));
            }
        }
        
        // Find arbitrage opportunities
        for (bid_exchange, bid_price, bid_size) in &best_bids {
            for (ask_exchange, ask_price, ask_size) in &best_asks {
                if bid_exchange != ask_exchange && bid_price > ask_price {
                    let spread = bid_price - ask_price;
                    let spread_bps = (spread / ask_price) * 10000.0;
                    let max_size = bid_size.min(*ask_size);
                    let profit = spread * max_size;
                    
                    if spread_bps > 1.0 {  // Only show opportunities > 1 bps
                        println!("🚀 ARBITRAGE OPPORTUNITY:");
                        println!("   Buy  {} at {:.2} (size: {:.4})", ask_exchange, ask_price, ask_size);
                        println!("   Sell {} at {:.2} (size: {:.4})", bid_exchange, bid_price, bid_size);
                        println!("   Spread: {:.2} ({:.2} bps)", spread, spread_bps);
                        println!("   Max size: {:.4}, Potential profit: {:.2}", max_size, profit);
                        println!();
                    }
                }
            }
        }
    }
}

impl OrderbookHookHandler for ArbitrageDetector {
  
    
    fn on_snapshot(&self, orderbook: tentacle::LocalOrderbook) {
        let orderbooks = self.orderbooks.clone();
        let symbol = orderbook.symbol.clone();
        let orderbook = orderbook.clone();
        tokio::spawn(async move {
            let mut books = orderbooks.lock().await;
            books.insert(symbol, orderbook);
        });
    }
    
    fn on_update(&self, update: tentacle::OrderbookUpdate) {
        let orderbooks = self.orderbooks.clone();
        let symbol = update.symbol.clone();
        let update = update.clone();
        tokio::spawn(async move {
            let mut books = orderbooks.lock().await;
            if let Some(book) = books.get_mut(&symbol) {
                book.apply_update(update);
            }
        });
    }
    
   
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Hook-based Arbitrage Detection ===\n");
    println!("This example uses hooks for maximum performance arbitrage detection.");
    println!("Hooks provide direct function calls with minimal latency.\n");

    let detector = Arc::new(ArbitrageDetector::new());
    
    // Setup Bybit
    let bybit_handler = detector.clone();
    let bybit_adapter = UnifiedAdapter::hook(ExchangeType::Bybit, bybit_handler);
    let mut bybit = BybitExchange::new().init_public_clients(1, Some(bybit_adapter));
    
    // Setup OKX
    let okx_handler = detector.clone();
    let okx_adapter = UnifiedAdapter::hook(ExchangeType::OKX, okx_handler);
    let mut okx = OkxExchange::new().init_public_clients(1, Some(okx_adapter));
    
    // Start exchanges
    tokio::spawn(async move {
        let _ = bybit.initialization().await;
        let _ = bybit.subscribe_market_data(&["BTCUSDT".to_string()]).await;
    });
    
    tokio::spawn(async move {
        let _ = okx.initialization().await;
        let _ = okx.subscribe_market_data(&["BTC-USDT-SWAP".to_string()]).await;
    });

    println!("Starting arbitrage detection...\n");
    println!("Looking for price differences between Bybit and OKX...\n");

    // Keep running
    tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;

    println!("Arbitrage detection completed.");
    Ok(())
}
