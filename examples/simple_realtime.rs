/// Simple Real-time Example: Monitor BTC price across exchanges
/// 
/// This example shows a minimal setup to monitor Bitcoin price in real-time
/// across multiple exchanges using the channel-based architecture.

use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter,
    public_client::{
        bybit::exchange::BybitExchange,
        okx::exchange::OkxExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use chrono::Utc;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("🔴 Live BTC/USDT Price Monitor\n");

    // Create channel
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(1000);
    
    // Setup Bybit
    let bybit_adapter = ChannelAdapter::new(ExchangeType::Bybit, sender.clone(), true);
    let mut bybit = BybitExchange::new().init_public_clients(1, Some(bybit_adapter));
    
    // Setup OKX
    let okx_adapter = ChannelAdapter::new(ExchangeType::OKX, sender.clone(), true);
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

    println!("Streaming prices... (Ctrl+C to stop)\n");

    // Process events
    while let Some(event) = receiver.recv().await {
        let now = Utc::now().timestamp_micros() as u64;
        match event {
            OrderbookEvent::Snapshot(ob) => {
                if let (Some((bid, _)), Some((ask, _))) = (ob.get_best_bid(), ob.get_best_ask()) {
                    let mid = (bid + ask) / 2.0;
                    println!("[{}] BTC: ${:.2}, timestamp: {}", ob.exchange_type, mid, now);
                }
            }
            OrderbookEvent::Error { exchange, error, .. } => {
                eprintln!("[{}] Error: {}", exchange, error);
            }
            _ => {}
        }
    }

    Ok(())
}

