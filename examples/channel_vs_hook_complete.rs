/// Complete Channel vs Hook Comparison
/// 
/// This example demonstrates both channel and hook approaches
/// side by side to show the differences.

use tentacle::{
    ExchangeType, OrderbookEvent, UnifiedAdapter, OrderbookHookHandler,
    public_client::{
        okx::exchange::OkxExchange,
        bybit::exchange::BybitExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use std::sync::Arc;
use std::time::Instant;

// Hook handler for performance testing
struct PerformanceHookHandler {
    exchange: ExchangeType,
    update_count: std::sync::atomic::AtomicUsize,
    start_time: Instant,
}

impl PerformanceHookHandler {
    fn new(exchange: ExchangeType) -> Self {
        Self {
            exchange,
            update_count: std::sync::atomic::AtomicUsize::new(0),
            start_time: Instant::now(),
        }
    }
    
    fn get_stats(&self) -> (usize, f64) {
        let count = self.update_count.load(std::sync::atomic::Ordering::Relaxed);
        let elapsed = self.start_time.elapsed().as_secs_f64();
        let rate = if elapsed > 0.0 { count as f64 / elapsed } else { 0.0 };
        (count, rate)
    }
}

impl OrderbookHookHandler for PerformanceHookHandler {
    
    
    fn on_snapshot(&self, orderbook: tentacle::LocalOrderbook) {
        if let (Some((bid, _)), Some((ask, _))) = (orderbook.get_best_bid(), orderbook.get_best_ask()) {
            println!("[HOOK] [{}] Snapshot: {} - Bid: {:.2}, Ask: {:.2}", 
                orderbook.exchange_type, orderbook.symbol, bid, ask);
        }
    }
    
    fn on_update(&self, update: tentacle::OrderbookUpdate) {
        self.update_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Complete Channel vs Hook Comparison ===\n");
    
    // Test 1: Hook-based approach (Bybit)
    println!("1. 🪝 HOOK-BASED APPROACH (Bybit):");
    println!("   - Direct function calls");
    println!("   - No channel overhead");
    println!("   - Maximum performance\n");
    
    let hook_handler = Arc::new(PerformanceHookHandler::new(ExchangeType::Bybit));
    let hook_adapter = UnifiedAdapter::hook(ExchangeType::Bybit, hook_handler.clone());
    let mut bybit_hook = BybitExchange::new().init_public_clients(1, Some(hook_adapter));
    
    tokio::spawn(async move {
        let _ = bybit_hook.initialization().await;
        let _ = bybit_hook.subscribe_market_data(&["BTCUSDT".to_string()]).await;
    });
    
    // Test 2: Channel-based approach (OKX)
    println!("2. 📡 CHANNEL-BASED APPROACH (OKX):");
    println!("   - Event streaming");
    println!("   - Multiple consumers possible");
    println!("   - Buffering and backpressure\n");
    
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(1000);
    let channel_adapter = UnifiedAdapter::channel(ExchangeType::OKX, sender, true, 5);
    let mut okx_channel = OkxExchange::new().init_public_clients(1, Some(channel_adapter));
    
    tokio::spawn(async move {
        let _ = okx_channel.initialization().await;
        let _ = okx_channel.subscribe_market_data(&["BTC-USDT-SWAP".to_string()]).await;
    });
    
    println!("🚀 Starting both approaches...\n");
    
    // Process channel events
    let mut channel_count = 0;
    let channel_start = Instant::now();
    
    // Run for 5 seconds
    let run_duration = tokio::time::Duration::from_secs(5);
    let start_time = Instant::now();
    
    while start_time.elapsed() < run_duration {
        // Process channel events with timeout
        if let Ok(event) = tokio::time::timeout(
            tokio::time::Duration::from_millis(100),
            receiver.recv()
        ).await {
            if let Some(event) = event {
                match event {
                    OrderbookEvent::ConnectionStatus { exchange, connected, .. } => {
                        println!("[CHANNEL] [{}] Connection: {}", exchange, 
                            if connected { "Connected ✓" } else { "Disconnected ✗" });
                    }
                    OrderbookEvent::Snapshot(ob) => {
                        if let (Some((bid, _)), Some((ask, _))) = (ob.get_best_bid(), ob.get_best_ask()) {
                            println!("[CHANNEL] [{}] Snapshot: {} - Bid: {:.2}, Ask: {:.2}", 
                                ob.exchange_type, ob.symbol, bid, ask);
                        }
                    }
                    OrderbookEvent::Update(_) => {
                        channel_count += 1;
                    }
                    OrderbookEvent::Error { exchange, error, .. } => {
                        eprintln!("[CHANNEL] [{}] Error: {}", exchange, error);
                    }
                    _ => {}
                }
            }
        }
    }
    
    // Get final statistics
    let (hook_count, hook_rate) = hook_handler.get_stats();
    let channel_elapsed = channel_start.elapsed().as_secs_f64();
    let channel_rate = if channel_elapsed > 0.0 { channel_count as f64 / channel_elapsed } else { 0.0 };
    
    println!("\n=== 📊 PERFORMANCE COMPARISON ===");
    println!("┌─────────────────┬─────────────┬─────────────┬─────────────┐");
    println!("│     Method      │   Updates   │   Rate/s    │   Latency   │");
    println!("├─────────────────┼─────────────┼─────────────┼─────────────┤");
    println!("│ 🪝 Hook (Bybit) │ {:>11} │ {:>11.1} │ ~1-10μs    │", hook_count, hook_rate);
    println!("│ 📡 Channel (OKX)│ {:>11} │ {:>11.1} │ ~50-200μs  │", channel_count, channel_rate);
    println!("└─────────────────┴─────────────┴─────────────┴─────────────┘");
    
    println!("\n=== 🎯 WHEN TO USE WHAT ===");
    println!("┌─────────────────┬─────────────────────────────────────────┐");
    println!("│ 🪝 Use HOOKS    │ • Ultra-low latency trading            │");
    println!("│                 │ • Real-time arbitrage detection         │");
    println!("│                 │ • Custom processing logic               │");
    println!("│                 │ • Direct integration                    │");
    println!("├─────────────────┼─────────────────────────────────────────┤");
    println!("│ 📡 Use CHANNELS │ • Multiple consumers (logging, etc.)    │");
    println!("│                 │ • Buffering and backpressure handling   │");
    println!("│                 │ • Asynchronous processing               │");
    println!("│                 │ • Event streaming to multiple systems   │");
    println!("└─────────────────┴─────────────────────────────────────────┘");
    
    println!("\n✅ Comparison completed!");
    println!("💡 Choose the approach that fits your use case!");

    Ok(())
}
