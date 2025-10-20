/// Example: Hook vs Channel Comparison
/// 
/// This example demonstrates the difference between using hooks (direct function calls)
/// and channels (event streaming) for processing orderbook data.

use tentacle::{
    ExchangeType, OrderbookEvent, UnifiedAdapter, OrderbookHookHandler,
    public_client::{
        bybit::exchange::BybitExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use std::sync::Arc;

// Custom hook handler implementation
struct CustomHookHandler {
    exchange: ExchangeType,
    update_count: Arc<std::sync::atomic::AtomicUsize>,
}

impl CustomHookHandler {
    fn new(exchange: ExchangeType) -> Self {
        Self {
            exchange,
            update_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

impl OrderbookHookHandler for CustomHookHandler {
   
    
    fn on_snapshot(&self, orderbook: tentacle::LocalOrderbook) {
        if let (Some((bid, _)), Some((ask, _))) = (orderbook.get_best_bid(), orderbook.get_best_ask()) {
            println!("[HOOK] [{}] Snapshot: {} - Bid: {:.2}, Ask: {:.2}, Spread: {:.2}", 
                orderbook.exchange_type, orderbook.symbol, bid, ask, ask - bid);
        }
    }
    
    fn on_update(&self, update: tentacle::OrderbookUpdate) {
        let count = self.update_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if count % 100 == 0 {  // Print every 100 updates
            println!("[HOOK] [{}] Update #{}: {} - {} levels", 
                update.exchange_type, count, update.symbol, 
                update.bids.len() + update.asks.len());
        }
    }
    
   
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Hook vs Channel Comparison ===\n");
    
    // Test 1: Hook-based approach
    println!("1. Testing HOOK-based approach (direct function calls):");
    println!("   - Lower latency (no channel overhead)");
    println!("   - Direct control flow");
    println!("   - Custom processing logic\n");
    
    let hook_handler = Arc::new(CustomHookHandler::new(ExchangeType::Bybit));
    let hook_adapter = UnifiedAdapter::hook(ExchangeType::Bybit, hook_handler.clone());
    
    let mut bybit_hook = BybitExchange::new().init_public_clients(1, Some(hook_adapter));
    
    tokio::spawn(async move {
        let _ = bybit_hook.initialization().await;
        let _ = bybit_hook.subscribe_market_data(&["BTCUSDT".to_string()]).await;
    });
    
    // Wait a bit for hook processing
    tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
    
    println!("\n2. Testing CHANNEL-based approach (event streaming):");
    println!("   - Asynchronous processing");
    println!("   - Multiple consumers possible");
    println!("   - Buffering and backpressure handling\n");
    
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(1000);
    let channel_adapter = UnifiedAdapter::channel(ExchangeType::Bybit, sender, true, 5);
    let mut bybit_channel = BybitExchange::new().init_public_clients(1, Some(channel_adapter));
    
    tokio::spawn(async move {
        let _ = bybit_channel.initialization().await;
        let _ = bybit_channel.subscribe_market_data(&["BTCUSDT".to_string()]).await;
    });
    
    // Process channel events
    let mut channel_count = 0;
    let start_time = std::time::Instant::now();
    
    while let Some(event) = receiver.recv().await {
        match event {
            OrderbookEvent::ConnectionStatus { exchange, connected, .. } => {
                println!("[CHANNEL] [{}] Connection: {}", exchange, 
                    if connected { "Connected" } else { "Disconnected" });
            }
            OrderbookEvent::Snapshot(ob) => {
                if let (Some((bid, _)), Some((ask, _))) = (ob.get_best_bid(), ob.get_best_ask()) {
                    println!("[CHANNEL] [{}] Snapshot: {} - Bid: {:.2}, Ask: {:.2}, Spread: {:.2}", 
                        ob.exchange_type, ob.symbol, bid, ask, ask - bid);
                }
            }
            OrderbookEvent::Update(update) => {
                channel_count += 1;
                if channel_count % 100 == 0 {
                    println!("[CHANNEL] [{}] Update #{}: {} - {} levels", 
                        update.exchange_type, channel_count, update.symbol, 
                        update.bids.len() + update.asks.len());
                }
            }
            OrderbookEvent::Error { exchange, error, .. } => {
                eprintln!("[CHANNEL] [{}] Error: {}", exchange, error);
            }
            _ => {}
        }
        
        // Run for 3 seconds
        if start_time.elapsed().as_secs() >= 3 {
            break;
        }
    }
    
    println!("\n=== Summary ===");
    println!("Hook updates processed: {}", hook_handler.update_count.load(std::sync::atomic::Ordering::Relaxed));
    println!("Channel updates processed: {}", channel_count);
    println!("\nChoose your approach:");
    println!("- Use HOOKS for: Low latency, direct control, custom logic");
    println!("- Use CHANNELS for: Multiple consumers, buffering, async processing");

    Ok(())
}
