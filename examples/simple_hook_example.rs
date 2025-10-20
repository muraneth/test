use std::sync::Arc;
/// Simple Hook Example
///
/// This example shows how to use hooks for direct function calls
/// instead of channel-based streaming.
use tentacle::{
    public_client::{okx::exchange::OkxExchange, traits::Exchange},
    ExchangeType, OrderbookHookHandler, UnifiedAdapter,
};

// Simple hook handler that prints orderbook data
struct SimpleOrderbookHandler {
    exchange: ExchangeType,
    update_count: std::sync::atomic::AtomicUsize,
}

impl SimpleOrderbookHandler {
    fn new(exchange: ExchangeType) -> Self {
        Self {
            exchange,
            update_count: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl OrderbookHookHandler for SimpleOrderbookHandler {
    fn on_update(&self, update: tentacle::OrderbookUpdate) {
        let count = self
            .update_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if count % 50 == 0 {
            // Print every 50 updates
            println!(
                "🔄 [{}] Update #{}: {} - {} levels",
                update.exchange_type,
                count,
                update.symbol,
                update.bids.len() + update.asks.len()
            );
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Simple Hook Example ===\n");
    println!("This example shows how hooks work with direct function calls.");
    println!("No channels involved - maximum performance!\n");

    // Create hook handler
    let handler = Arc::new(SimpleOrderbookHandler::new(ExchangeType::Bybit));

    // Create hook adapter
    let hook_adapter = UnifiedAdapter::hook(ExchangeType::Bybit, handler.clone());

    // Setup exchange with hook adapter
    let mut bybit = OkxExchange::new().init_public_clients(1, Some(hook_adapter));

    // Start exchange
    tokio::spawn(async move {
        let _ = bybit.initialization().await;
        let _ = bybit.subscribe_market_data(&["BTC".to_string()]).await;
    });

    println!("🚀 Starting hook-based orderbook processing...\n");
    println!("Watch the direct function calls in action!\n");

    // Let it run for 10 seconds
    tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;

    let final_count = handler
        .update_count
        .load(std::sync::atomic::Ordering::Relaxed);
    println!("\n✅ Hook processing completed!");
    println!("📈 Total updates processed: {}", final_count);
    println!(
        "⚡ Average: {:.1} updates/second",
        final_count as f64 / 10.0
    );

    Ok(())
}
