/// Example: Lighter (zkLighter) orderbook streaming
/// 
/// This example demonstrates connecting to Lighter DEX WebSocket API
/// to receive real-time L2 orderbook data.

use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter,
    public_client::{
        lighter::exchange::LighterExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use chrono::Utc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Lighter (zkLighter) Orderbook Example ===\n");

    // Create channel
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(1000);
    
    // Setup Lighter with adapter
    let adapter = ChannelAdapter::new(ExchangeType::Lighter, sender, true);
    let mut lighter = LighterExchange::new()
        .init_public_clients(1, Some(adapter));
    
    // Lighter uses market indices: "0", "1", "2", etc.
    // For this example, we'll subscribe to market 0 (usually BTC-USD)
    let markets = vec!["0".to_string(), "1".to_string()];
    
    println!("Connecting to Lighter DEX...");
    println!("Subscribing to markets: {:?}\n", markets);
    
    // Start exchange
    tokio::spawn(async move {
        if let Err(e) = lighter.initialization().await {
            eprintln!("Initialization error: {}", e);
            return;
        }
        
        if let Err(e) = lighter.subscribe_market_data(&markets).await {
            eprintln!("Subscription error: {}", e);
        }
    });

    println!("Listening for orderbook updates...\n");
    let mut event_count = 0;

    // Process events
    while let Some(event) = receiver.recv().await {
        event_count += 1;
        let now = Utc::now().timestamp_micros() as u64;
        
        match event {
            OrderbookEvent::ConnectionStatus { connected, message, .. } => {
                println!("[{}] {} - {}",
                    event_count,
                    if connected { "✓ Connected" } else { "✗ Disconnected" },
                    message
                );
            }
            
            OrderbookEvent::Update(update) => {
                let latency = now - update.local_timestamp_micros;
                println!("[{}] Update: Market {} | Bids: {}, Asks: {} | Latency: {}μs",
                    event_count,
                    update.inst_id,
                    update.bids.len(),
                    update.asks.len(),
                    latency
                );
            }
            
            OrderbookEvent::Snapshot(ob) => {
                if let (Some((bid_px, bid_sz)), Some((ask_px, ask_sz))) = 
                    (ob.get_best_bid(), ob.get_best_ask()) {
                    
                    let mid = (bid_px + ask_px) / 2.0;
                    let spread = ask_px - bid_px;
                    let spread_bps = (spread / mid) * 10000.0;
                    
                    println!("[{}] Market {} | Mid: ${:.2} | Spread: {:.2}bps | Bid: {:.4} @ ${:.2} | Ask: {:.4} @ ${:.2}",
                        event_count,
                        ob.symbol,
                        mid,
                        spread_bps,
                        bid_sz,
                        bid_px,
                        ask_sz,
                        ask_px
                    );
                }
            }
            
            OrderbookEvent::Error { symbol, error, .. } => {
                eprintln!("[{}] Error{}: {}",
                    event_count,
                    symbol.map(|s| format!(" on market {}", s)).unwrap_or_default(),
                    error
                );
            }
            
            _ => {}
        }

        // Stop after 100 events for demo
        if event_count >= 100 {
            println!("\nReceived 100 events, stopping...");
            break;
        }
    }

    println!("\n=== Example completed ===");
    Ok(())
}

