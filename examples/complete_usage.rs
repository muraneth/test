/// Complete Usage Example: Real-world orderbook streaming with Tentacle
/// 
/// This example demonstrates a complete, production-ready setup for streaming
/// orderbook data from multiple exchanges using the channel-based architecture.

use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter,
    public_client::{
        bybit::exchange::BybitExchange,
        okx::exchange::OkxExchange,
        bitget::exchange::BitgetExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use std::collections::HashMap;
use chrono::Utc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Complete Tentacle Usage Example ===\n");

    // Step 1: Create a channel for orderbook events
    let channel_buffer_size = 10000;
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(channel_buffer_size);
    
    println!("✓ Created channel with buffer size: {}\n", channel_buffer_size);

    // Step 2: Define trading symbols
    let symbols = vec![
        "BTC".to_string(),
        "ETH".to_string(),
        "SOL".to_string(),
    ];
    let mut bybit_symbols = vec![];
    for symbol in symbols.clone() {
        bybit_symbols.push(format!("{}USDT", symbol));
    }
    let mut okx_symbols = vec![];
    for symbol in symbols.clone() {
        okx_symbols.push(format!("{}-USDT-SWAP", symbol));
    }

    println!("✓ Symbols to track: {:?}\n", symbols);

    // Step 3: Initialize exchanges with ChannelAdapter
    
    // Bybit Exchange
    let bybit_adapter = ChannelAdapter::new(
        ExchangeType::Bybit,
        sender.clone(),
        false, // maintain local orderbooks
    );
    
    let mut bybit_exchange = BybitExchange::new()
        .init_public_clients(2, Some(bybit_adapter.clone()));
    
    println!("✓ Initialized Bybit exchange with 2 connections");

    // OKX Exchange
    let okx_adapter = ChannelAdapter::new(
        ExchangeType::OKX,
        sender.clone(),
        false,
    );
    
    let mut okx_exchange = OkxExchange::new()
        .init_public_clients(2, Some(okx_adapter.clone()));
    
    println!("✓ Initialized OKX exchange with 2 connections");

    // Step 4: Start connections in background tasks
    println!("Starting exchange connections...\n");

    // Start Bybit
    tokio::spawn(async move {
        if let Err(e) = bybit_exchange.initialization().await {
            eprintln!("Bybit initialization error: {}", e);
            return;
        }
        
        if let Err(e) = bybit_exchange.subscribe_market_data(&bybit_symbols).await {
            eprintln!("Bybit subscription error: {}", e);
        }
    });

    // Start OKX
    tokio::spawn(async move {
        if let Err(e) = okx_exchange.initialization().await {
            eprintln!("OKX initialization error: {}", e);
            return;
        }
        
        if let Err(e) = okx_exchange.subscribe_market_data(&okx_symbols).await {
            eprintln!("OKX subscription error: {}", e);
        }
    });

    

    // Step 5: Process orderbook events
    println!("Listening for orderbook events...\n");
    println!("{:-<80}", "");

    let mut event_stats = EventStats::new();
    let mut orderbook_cache: HashMap<String, f64> = HashMap::new();

    while let Some(event) = receiver.recv().await {
        event_stats.total_events += 1;

        match event {
            OrderbookEvent::ConnectionStatus { exchange, connected, message } => {
                event_stats.connection_events += 1;
                println!("🔌 [{}] {} - {}",
                    exchange,
                    if connected { "✓ Connected" } else { "✗ Disconnected" },
                    message
                );
            }
            
            OrderbookEvent::SubscriptionConfirmed { exchange, symbols } => {
                event_stats.subscription_events += 1;
                println!("📡 [{}] Subscribed to {} symbols", exchange, symbols.len());
            }
            
            OrderbookEvent::Update(update) => {
                let now = Utc::now().timestamp_micros() as u64;
                let timediff = now - update.local_timestamp_micros;

                println!("exchange: {}, inst_id: {}, timediff: {}", update.exchange_type, update.inst_id, timediff);
                event_stats.update_events += 1;
                
                // Calculate mid price
                if !update.bids.is_empty() && !update.asks.is_empty() {
                    let best_bid = update.bids[0].price;
                    let best_ask = update.asks[0].price;
                    let mid_price = (best_bid + best_ask) / 2.0;
                    let spread = best_ask - best_bid;
                    let spread_bps = (spread / mid_price) * 10000.0;
                    
                    let key = format!("{}:{}", update.exchange_type, update.inst_id);
                    
                    // Only print if price changed significantly
                    if let Some(&last_price) = orderbook_cache.get(&key) {
                        let price_change = ((mid_price - last_price) / last_price * 100.0).abs();
                        if price_change > 0.01 { // 0.01% change
                            println!("📊 [{}] {} | Mid: ${:.2} | Spread: {:.2} bps | Δ{:.3}%",
                                update.exchange_type,
                                update.inst_id,
                                mid_price,
                                spread_bps,
                                (mid_price - last_price) / last_price * 100.0
                            );
                        }
                    } else {
                        println!("📊 [{}] {} | Mid: ${:.2} | Spread: {:.2} bps",
                            update.exchange_type,
                            update.inst_id,
                            mid_price,
                            spread_bps
                        );
                    }
                    
                    orderbook_cache.insert(key, mid_price);
                }
            }
            
            OrderbookEvent::Snapshot(orderbook) => {
                event_stats.snapshot_events += 1;
                
                if let (Some((bid_price, bid_amt)), Some((ask_price, ask_amt))) = 
                    (orderbook.get_best_bid(), orderbook.get_best_ask()) {
                    
                    let mid_price = (bid_price + ask_price) / 2.0;
                    let spread = ask_price - bid_price;
                    let spread_bps = (spread / mid_price) * 10000.0;
                    
                    // Print compact snapshot
                    if event_stats.snapshot_events % 10 == 0 { // Print every 10th snapshot
                        println!("📸 [{}] {} | Bid: ${:.2}×{:.4} | Ask: ${:.2}×{:.4} | Spread: {:.1}bps",
                            orderbook.exchange_type,
                            orderbook.symbol,
                            bid_price,
                            bid_amt,
                            ask_price,
                            ask_amt,
                            spread_bps
                        );
                    }
                }
            }
            
            OrderbookEvent::Error { exchange, symbol, error } => {
                event_stats.error_events += 1;
                eprintln!("❌ [{}] Error: {}", exchange, error);
                if let Some(sym) = symbol {
                    eprintln!("   Symbol: {}", sym);
                }
            }
            
            OrderbookEvent::Heartbeat { exchange, .. } => {
                event_stats.heartbeat_events += 1;
                // Heartbeats are silent, just counting
            }
        }

        // Print stats periodically
        if event_stats.total_events % 100 == 0 {
            println!("{:-<80}", "");
            event_stats.print();
            println!("{:-<80}\n", "");
        }

        // Run for a limited time (for demo)
        if event_stats.total_events >= 500 {
            println!("\n{:=<80}", "");
            println!("Reached 500 events, stopping demo...");
            break;
        }
    }

    // Final statistics
    println!("\n{:=<80}", "");
    println!("FINAL STATISTICS");
    println!("{:=<80}", "");
    event_stats.print();
    println!("\nTracked {} unique orderbooks", orderbook_cache.len());
    println!("\nOrderbook summary:");
    for (key, price) in orderbook_cache.iter().take(10) {
        println!("  {} | Last: ${:.2}", key, price);
    }
    
    println!("\n{:=<80}", "");
    println!("=== Example Completed Successfully ===");
    Ok(())
}

/// Statistics tracker for events
struct EventStats {
    total_events: u64,
    connection_events: u64,
    subscription_events: u64,
    update_events: u64,
    snapshot_events: u64,
    error_events: u64,
    heartbeat_events: u64,
}

impl EventStats {
    fn new() -> Self {
        Self {
            total_events: 0,
            connection_events: 0,
            subscription_events: 0,
            update_events: 0,
            snapshot_events: 0,
            error_events: 0,
            heartbeat_events: 0,
        }
    }

    fn print(&self) {
        println!("📈 Event Statistics:");
        println!("   Total:         {}", self.total_events);
        println!("   Connections:   {}", self.connection_events);
        println!("   Subscriptions: {}", self.subscription_events);
        println!("   Updates:       {}", self.update_events);
        println!("   Snapshots:     {}", self.snapshot_events);
        println!("   Heartbeats:    {}", self.heartbeat_events);
        println!("   Errors:        {}", self.error_events);
    }
}

