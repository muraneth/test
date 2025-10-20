use chrono::Utc;
use std::collections::HashMap;
/// Example: Traditional Orderbook Display
///
/// This example shows how to display orderbooks in the traditional format
/// with asks on top and bids on bottom.
use tentacle::{
    public_client::{bybit::exchange::BybitExchange, okx::exchange::OkxExchange, traits::Exchange},
    ExchangeType, OrderbookDisplay, OrderbookEvent, UnifiedAdapter,
};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Traditional Orderbook Display ===\n");

    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(1000);

    // Setup Bybit
    let bybit_adapter = UnifiedAdapter::channel(ExchangeType::Bybit, sender.clone());

    let mut bybit = BybitExchange::new().init_public_clients(1, Some(bybit_adapter));

    // Setup OKX
    let okx_adapter = UnifiedAdapter::channel(ExchangeType::OKX, sender.clone());
    let mut okx = OkxExchange::new().init_public_clients(1, Some(okx_adapter));

    // Start exchanges
    // tokio::spawn(async move {
    //     let _ = bybit.initialization().await;
    //     let _ = bybit.subscribe_market_data(&["BTCUSDT".to_string()]).await;
    // });

    tokio::spawn(async move {
        let _ = okx.initialization().await;
        let _ = okx.subscribe_market_data(&["BTC".to_string()]).await;
    });

    println!("Connecting to exchanges...\n");

    // Process events
    while let Some(event) = receiver.recv().await {
        match event {
            OrderbookEvent::ConnectionStatus {
                exchange,
                connected,
                ..
            } => {
                println!(
                    "{} is {}",
                    exchange,
                    if connected {
                        "connected ✓"
                    } else {
                        "disconnected ✗"
                    }
                );
            }
            OrderbookEvent::Update(update) => {
                println!("update: {:?}", update);
            }

            OrderbookEvent::Snapshot(ob) => {
                let key = format!("{}:{}", ob.exchange_type, ob.symbol);
                let now = Utc::now().timestamp_micros() as u64;
                println!(
                    "snapshot local time cost: {}",
                    now - ob.last_update_local_timestamp_micros
                );
                if ob.is_valid() {
                    // Traditional display (10 levels)
                    println!("{}", ob.display_traditional(30));
                }
            }

            OrderbookEvent::Error {
                exchange, error, ..
            } => {
                eprintln!("[{}] Error: {}", exchange, error);
            }

            _ => {}
        }
    }

    Ok(())
}
