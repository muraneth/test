/// Example: Basic usage of Tentacle orderbook streaming library
/// 
/// This example shows how an external project would use Tentacle to receive
/// real-time orderbook data from cryptocurrency exchanges.

use tentacle::{
    ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig,
};
use tokio;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Tentacle Orderbook Streaming Example ===\n");

    // Step 1: Create a configuration
    let config = StreamConfig::new()
        .with_exchanges(vec![
            // ExchangeType::Bybit,
            ExchangeType::OKX,
            // ExchangeType::Bitget,
        ])
        .with_symbols(vec![
            "BTC".to_string(),
            // "ETH".to_string(),
            // "SOL".to_string(),
        ])
        .with_connections_per_exchange(2)
        .with_channel_buffer_size(10000)
        .with_auto_reconnect(true);

    println!("Configuration:");
    println!("  Exchanges: {:?}", config.exchanges);
    println!("  Symbols: {:?}", config.symbols);
    println!("  Connections per exchange: {}", config.connections_per_exchange);
    println!("  Channel buffer size: {}\n", config.channel_buffer_size);

    // Step 2: Create the manager and receiver channel
    let (mut manager, mut receiver) = OrderbookStreamManager::create_with_channel(config)?;

    println!("Manager created successfully!\n");

    // Step 3: Start the stream in a separate task
    let manager_handle = tokio::spawn(async move {
        if let Err(e) = manager.start().await {
            eprintln!("Error starting stream: {}", e);
        }
        
        // Keep the manager alive
        tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;
        
        if let Err(e) = manager.stop().await {
            eprintln!("Error stopping stream: {}", e);
        }
    });

    // Step 4: Consume events from the channel
    let receiver_handle = tokio::spawn(async move {
        let mut event_count = 0;
        
        while let Some(event) = receiver.recv().await {
            event_count += 1;
            
            match event {
                OrderbookEvent::ConnectionStatus { exchange, connected, message } => {
                    println!("[{}] Connection: {} - {}",
                        event_count,
                        exchange,
                        if connected { "Connected" } else { "Disconnected" }
                    );
                    println!("  Message: {}\n", message);
                }
                
                OrderbookEvent::SubscriptionConfirmed { exchange, symbols } => {
                    println!("[{}] Subscription confirmed on {}",
                        event_count,
                        exchange
                    );
                    println!("  Symbols: {:?}\n", symbols);
                }
                
                OrderbookEvent::Update(update) => {
                    // println!("[{}], Channel: {}, Exchange: {}, Symbol: {}",
                    //     event_count,
                    //     update.channel,
                    //     update.exchange_type,
                    //     update.inst_id
                    // );
                    // println!("  Bids: {} levels, Asks: {} levels",
                    //     update.bids.len(),
                    //     update.asks.len()
                    // );
                    // if !update.bids.is_empty() {
                    //     println!("  Best Bid: {} @ {}",
                    //         update.bids[0].amount,
                    //         update.bids[0].price
                    //     );
                    // }
                    // if !update.asks.is_empty() {
                    //     println!("  Best Ask: {} @ {}",
                    //         update.asks[0].amount,
                    //         update.asks[0].price
                    //     );
                    // }
                    println!();
                }
                
                OrderbookEvent::Snapshot(orderbook) => {
                    println!("[{}], Orderbook Snapshot: {} - {}",
                        event_count,
                        orderbook.exchange_type,
                        orderbook.symbol
                    );
                    println!("  Bids: {} , Asks: {} ",
                        orderbook.bids.iter().map(|bid| format!("{} @ {}", bid.amount, bid.price)).collect::<Vec<String>>().join(", "),
                        orderbook.asks.iter().map(|ask| format!("{} @ {}", ask.amount, ask.price)).collect::<Vec<String>>().join(", ")
                    );
                    // if let Some((bid_price, bid_amount)) = orderbook.get_best_bid() {
                    //     println!("  Best Bid: {} @ {}", bid_amount, bid_price);
                    // }
                    // if let Some((ask_price, ask_amount)) = orderbook.get_best_ask() {
                    //     println!("  Best Ask: {} @ {}", ask_amount, ask_price);
                    // }
                    // println!("  Valid: {}, Initialized: {}\n",
                    //     orderbook.is_valid(),
                    //     orderbook.is_initialized
                    // );
                }
                
                OrderbookEvent::Error { exchange, symbol, error } => {
                    eprintln!("[{}] Error on {}: {}",
                        event_count,
                        exchange,
                        error
                    );
                    if let Some(sym) = symbol {
                        eprintln!("  Symbol: {}\n", sym);
                    }
                }
                
                OrderbookEvent::Heartbeat { exchange, timestamp } => {
                    // Uncomment to see heartbeats
                    // println!("[{}] Heartbeat from {} at {}\n",
                    //     event_count,
                    //     exchange,
                    //     timestamp
                    // );
                }
            }
            
            // Stop after 100 events for demo purposes
           
        }
        
        println!("\nTotal events received: {}", event_count);
    });

    // Wait for both tasks to complete
    let _ = tokio::join!(manager_handle, receiver_handle);

    println!("\n=== Example completed ===");
    Ok(())
}

