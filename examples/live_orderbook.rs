/// Example: Live Updating Orderbook Display
/// 
/// This example demonstrates a live-updating orderbook display
/// that refreshes in place (like a real trading terminal).

use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter, OrderbookDisplay,
    public_client::{
        bybit::exchange::BybitExchange,
        okx::exchange::OkxExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use std::io::{self, Write};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Live Orderbook Display ===");
    println!("Press Ctrl+C to exit\n");

    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(1000);
    
    let adapter = ChannelAdapter::new(ExchangeType::Bybit, sender, true, 5);
    // let mut bybit = BybitExchange::new().init_public_clients(1, Some(adapter));
    let mut okx = OkxExchange::new().init_public_clients(1, Some(adapter));
    // tokio::spawn(async move {
    //     let _ = bybit.initialization().await;
    //     let _ = bybit.subscribe_market_data(&["BTCUSDT".to_string(), "ETHUSDT".to_string()]).await;
    // });
    tokio::spawn(async move {
        let _ = okx.initialization().await;
        let _ = okx.subscribe_market_data(&["BTC-USDT-SWAP".to_string(), "ETH-USDT-SWAP".to_string()]).await;
    });
    let mut update_count = 0;

    while let Some(event) = receiver.recv().await {
        if let OrderbookEvent::Snapshot(ob) = event {
            if ob.is_valid() {
                update_count += 1;
                
                // Clear screen (ANSI escape code)
                print!("\x1B[2J\x1B[1;1H");
                
                // Display header
                println!("╔═══════════════════════════════════════════════╗");
                println!("║     LIVE ORDERBOOK - Update #{}              ║", update_count);
                println!("╚═══════════════════════════════════════════════╝\n");
                
                // Display orderbook
                print!("{}", ob.display_traditional(15));
                
                // Display compact info
                println!("\n{}", ob.display_compact());
                
                // Flush output
                io::stdout().flush()?;
                
                // Only update once per symbol every 500ms to avoid flicker
                tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
            }
        }
    }

    Ok(())
}

