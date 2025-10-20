/// Example: Multi-Exchange Orderbook Comparison
/// 
/// Display orderbooks from multiple exchanges side-by-side

use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter, OrderbookDisplay,
    public_client::{
        bybit::exchange::BybitExchange,
        okx::exchange::OkxExchange,
        hyperliquid::exchange::HyperliquidExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use std::collections::HashMap;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Multi-Exchange Orderbook Comparison ===\n");

    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(5000);
    
    // Setup exchanges
    let bybit_adapter = ChannelAdapter::new(ExchangeType::Bybit, sender.clone(), true);
    let mut bybit = BybitExchange::new().init_public_clients(1, Some(bybit_adapter));
    
    let okx_adapter = ChannelAdapter::new(ExchangeType::OKX, sender.clone(), true);
    let mut okx = OkxExchange::new().init_public_clients(1, Some(okx_adapter));
    
    let hyperliquid_adapter = ChannelAdapter::new(ExchangeType::Hyperliquid, sender.clone(), true);
    let mut hyperliquid = HyperliquidExchange::new().init_public_clients(1, Some(hyperliquid_adapter));
    
    // Start exchanges
    tokio::spawn(async move {
        let _ = bybit.initialization().await;
        let _ = bybit.subscribe_market_data(&["BTCUSDT".to_string()]).await;
    });
    
    tokio::spawn(async move {
        let _ = okx.initialization().await;
        let _ = okx.subscribe_market_data(&["BTC-USDT-SWAP".to_string()]).await;
    });
    
    tokio::spawn(async move {
        let _ = hyperliquid.initialization().await;
        let _ = hyperliquid.subscribe_market_data(&["BTC".to_string()]).await;
    });

    println!("Connecting to exchanges...\n");

    let mut orderbooks: HashMap<String, tentacle::LocalOrderbook> = HashMap::new();
    let mut last_display = std::time::Instant::now();

    while let Some(event) = receiver.recv().await {
        match event {
            OrderbookEvent::Snapshot(ob) => {
                if ob.is_valid() {
                    let key = format!("{}:{}", ob.exchange_type, ob.symbol);
                    orderbooks.insert(key, ob);
                    
                    // Display all orderbooks every 2 seconds
                    if last_display.elapsed().as_secs() >= 2 {
                        display_all_orderbooks(&orderbooks);
                        last_display = std::time::Instant::now();
                    }
                }
            }
            OrderbookEvent::ConnectionStatus { exchange, connected, .. } => {
                if connected {
                    println!("✓ {} connected", exchange);
                }
            }
            _ => {}
        }
    }

    Ok(())
}

fn display_all_orderbooks(orderbooks: &HashMap<String, tentacle::LocalOrderbook>) {
    // Clear screen
    print!("\x1B[2J\x1B[1;1H");
    
    println!("╔═══════════════════════════════════════════════════════════════════════╗");
    println!("║           BTC ORDERBOOK COMPARISON ACROSS EXCHANGES                   ║");
    println!("╚═══════════════════════════════════════════════════════════════════════╝\n");
    
    // Display each orderbook
    for (key, ob) in orderbooks.iter() {
        println!("{}", ob.display_traditional(5));
    }
    
    // Price comparison
    println!("\n╔═══════════════════════════════════════════════════════════════════════╗");
    println!("║                         PRICE COMPARISON                              ║");
    println!("╠═══════════════════╦════════════════╦════════════════╦═════════════════╣");
    println!("║    Exchange       ║   Best Bid     ║   Best Ask     ║   Mid Price     ║");
    println!("╠═══════════════════╬════════════════╬════════════════╬═════════════════╣");
    
    for (key, ob) in orderbooks.iter() {
        if let (Some((bid, _)), Some((ask, _))) = (ob.get_best_bid(), ob.get_best_ask()) {
            let mid = (bid + ask) / 2.0;
            println!("║ {:>17} ║ {:>14.2} ║ {:>14.2} ║ {:>15.2} ║",
                ob.exchange_type, bid, ask, mid);
        }
    }
    
    println!("╚═══════════════════╩════════════════╩════════════════╩═════════════════╝\n");
}

