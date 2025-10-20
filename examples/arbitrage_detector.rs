/// Arbitrage Detection Example: Find price differences across exchanges
/// 
/// This example demonstrates how to use Tentacle to detect arbitrage
/// opportunities by comparing prices across multiple exchanges.

use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter,
    public_client::{
        bybit::exchange::BybitExchange,
        okx::exchange::OkxExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;
use std::collections::HashMap;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("🔍 Arbitrage Opportunity Detector\n");

    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(5000);
    
    // Initialize exchanges
    let bybit_adapter = ChannelAdapter::new(ExchangeType::Bybit, sender.clone(), true);
    let mut bybit = BybitExchange::new().init_public_clients(1, Some(bybit_adapter));
    
    let okx_adapter = ChannelAdapter::new(ExchangeType::OKX, sender.clone(), true);
    let mut okx = OkxExchange::new().init_public_clients(1, Some(okx_adapter));
    
    // Symbols to monitor
    let symbols = vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()];
    
    // Start exchanges
    let bybit_symbols = symbols.clone();
    tokio::spawn(async move {
        let _ = bybit.initialization().await;
        let _ = bybit.subscribe_market_data(&bybit_symbols).await;
    });
    
    let okx_symbols = symbols.clone();
    tokio::spawn(async move {
        let _ = okx.initialization().await;
        let _ = okx.subscribe_market_data(&okx_symbols).await;
    });

    println!("Monitoring for arbitrage opportunities...\n");

    // Track prices by exchange and symbol
    let mut prices: HashMap<String, f64> = HashMap::new();

    while let Some(event) = receiver.recv().await {
        if let OrderbookEvent::Snapshot(ob) = event {
            if let (Some((bid, _)), Some((ask, _))) = (ob.get_best_bid(), ob.get_best_ask()) {
                let mid_price = (bid + ask) / 2.0;
                let key = format!("{}:{}", ob.exchange_type, ob.symbol);
                
                prices.insert(key.clone(), mid_price);
                
                // Check for arbitrage opportunities
                check_arbitrage(&prices, &ob.symbol);
            }
        }
    }

    Ok(())
}

fn check_arbitrage(prices: &HashMap<String, f64>, symbol: &str) {
    let bybit_key = format!("Bybit:{}", symbol);
    let okx_key = format!("OKX:{}", symbol);
    
    if let (Some(&bybit_price), Some(&okx_price)) = (prices.get(&bybit_key), prices.get(&okx_key)) {
        let diff = (bybit_price - okx_price).abs();
        let diff_pct = (diff / bybit_price) * 100.0;
        
        // Alert if difference > 0.1%
        if diff_pct > 0.1 {
            let (buy_exchange, sell_exchange) = if bybit_price < okx_price {
                ("Bybit", "OKX")
            } else {
                ("OKX", "Bybit")
            };
            
            println!("🚨 ARBITRAGE OPPORTUNITY for {}!", symbol);
            println!("   Buy on {} at ${:.2}", buy_exchange, bybit_price.min(okx_price));
            println!("   Sell on {} at ${:.2}", sell_exchange, bybit_price.max(okx_price));
            println!("   Profit: ${:.2} ({:.3}%)\n", diff, diff_pct);
        }
    }
}

