/// Example: Using a custom channel with Tentacle
/// 
/// This example demonstrates how to create your own channel and pass it to Tentacle,
/// giving you full control over the channel configuration.

use tentacle::{
    ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig,
};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Custom Channel Example ===\n");

    // Step 1: Create your own channel with custom buffer size
    let custom_buffer_size = 5000;
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(custom_buffer_size);

    println!("Created custom channel with buffer size: {}\n", custom_buffer_size);

    // Step 2: Create configuration
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit])
        .with_symbols(vec!["BTCUSDT".to_string()])
        .with_connections_per_exchange(1);

    // Step 3: Create manager with your custom sender
    let mut manager = OrderbookStreamManager::new(config, sender)?;

    println!("Manager created with custom channel!\n");

    // Start streaming
    manager.start().await?;
    println!("Streaming started...\n");

    // Consume a few events
    let mut count = 0;
    while let Some(event) = receiver.recv().await {
        count += 1;
        println!("[{}] Received: {:?}", count, event.exchange_type());
        
        if count >= 10 {
            break;
        }
    }

    // Stop streaming
    manager.stop().await?;
    println!("\nStreaming stopped.");
    println!("Total events received: {}", count);

    Ok(())
}

