/// Example: Multiple consumers using broadcast channel
/// 
/// This example shows how to have multiple consumers processing the same orderbook data
/// using Tokio's broadcast channel.

use tentacle::{
    ExchangeType, OrderbookEvent, StreamConfig,
};
use tokio::sync::broadcast;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Multi-Consumer Example ===\n");

    // Create a broadcast channel for multiple consumers
    let (broadcast_tx, _) = broadcast::channel::<OrderbookEvent>(1000);

    // Create an mpsc channel to receive from Tentacle
    let (mpsc_tx, mut mpsc_rx) = tokio::sync::mpsc::channel::<OrderbookEvent>(1000);

    // Spawn a bridge task that forwards from mpsc to broadcast
    let broadcast_tx_clone = broadcast_tx.clone();
    tokio::spawn(async move {
        while let Some(event) = mpsc_rx.recv().await {
            // Broadcast to all subscribers
            let _ = broadcast_tx_clone.send(event);
        }
    });

    // Create config
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit, ExchangeType::OKX])
        .with_symbols(vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]);

    println!("Configuration: {:?} exchanges, {:?} symbols\n",
        config.exchanges.len(),
        config.symbols.len()
    );

    // Create manager with the mpsc sender
    let mut manager = tentacle::OrderbookStreamManager::new(config, mpsc_tx)?;

    // Consumer 1: Log all events
    let mut consumer1_rx = broadcast_tx.subscribe();
    let consumer1 = tokio::spawn(async move {
        let mut count = 0;
        while let Ok(event) = consumer1_rx.recv().await {
            count += 1;
            if let Some(symbol) = event.symbol() {
                println!("[Consumer 1 - {}] {}", count, symbol);
            }
            
            if count >= 20 {
                break;
            }
        }
        println!("Consumer 1 finished with {} events", count);
    });

    // Consumer 2: Process only BTC events
    let mut consumer2_rx = broadcast_tx.subscribe();
    let consumer2 = tokio::spawn(async move {
        let mut count = 0;
        while let Ok(event) = consumer2_rx.recv().await {
            if let Some(symbol) = event.symbol() {
                if symbol.contains("BTC") {
                    count += 1;
                    println!("[Consumer 2 - BTC only - {}] {}", count, symbol);
                }
            }
            
            if count >= 10 {
                break;
            }
        }
        println!("Consumer 2 finished with {} BTC events", count);
    });

    // Consumer 3: Count events by exchange
    let mut consumer3_rx = broadcast_tx.subscribe();
    let consumer3 = tokio::spawn(async move {
        let mut bybit_count = 0;
        let mut okx_count = 0;
        let mut total = 0;
        
        while let Ok(event) = consumer3_rx.recv().await {
            total += 1;
            if let Some(exchange) = event.exchange_type() {
                match exchange {
                    ExchangeType::Bybit => bybit_count += 1,
                    ExchangeType::OKX => okx_count += 1,
                    _ => {}
                }
            }
            
            if total >= 20 {
                break;
            }
        }
        
        println!("Consumer 3 statistics:");
        println!("  Bybit: {} events", bybit_count);
        println!("  OKX: {} events", okx_count);
        println!("  Total: {} events", total);
    });

    // Start the stream
    println!("Starting stream...\n");
    manager.start().await?;

    // Wait for all consumers to finish
    let _ = tokio::join!(consumer1, consumer2, consumer3);

    // Stop the stream
    println!("\nStopping stream...");
    manager.stop().await?;

    println!("\n=== Example completed ===");
    Ok(())
}

