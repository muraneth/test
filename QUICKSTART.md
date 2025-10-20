# Quick Start Guide

Get up and running with Tentacle in 5 minutes!

## Installation

Add Tentacle to your `Cargo.toml`:

```toml
[dependencies]
tentacle = { path = "../path/to/tentacle" }
tokio = { version = "1.28", features = ["full"] }
```

## Your First Orderbook Stream

Create a new file `main.rs`:

```rust
use tentacle::{ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Configure what you want to stream
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit])
        .with_symbols(vec!["BTCUSDT".to_string()]);

    // 2. Create the manager and get a receiver
    let (mut manager, mut receiver) = 
        OrderbookStreamManager::create_with_channel(config)?;

    // 3. Start streaming (in background)
    tokio::spawn(async move {
        manager.start().await.unwrap();
    });

    // 4. Process orderbook updates
    while let Some(event) = receiver.recv().await {
        match event {
            OrderbookEvent::Snapshot(orderbook) => {
                if let Some((price, _)) = orderbook.get_best_bid() {
                    println!("Best Bid: {}", price);
                }
                if let Some((price, _)) = orderbook.get_best_ask() {
                    println!("Best Ask: {}", price);
                }
            }
            _ => {}
        }
    }

    Ok(())
}
```

Run it:

```bash
cargo run
```

## What's Happening?

1. **Configuration**: You specify which exchanges and symbols to monitor
2. **Channel Creation**: Tentacle creates a Tokio channel for sending orderbook data
3. **Background Streaming**: The manager connects to exchanges and starts streaming
4. **Event Processing**: Your code receives orderbook events through the channel

## Next Steps

### Monitor Multiple Exchanges

```rust
let config = StreamConfig::new()
    .with_exchanges(vec![
        ExchangeType::Bybit,
        ExchangeType::Okx,
        ExchangeType::Bitget,
    ])
    .with_symbols(vec![
        "BTCUSDT".to_string(),
        "ETHUSDT".to_string(),
    ]);
```

### Handle All Event Types

```rust
while let Some(event) = receiver.recv().await {
    match event {
        OrderbookEvent::ConnectionStatus { exchange, connected, .. } => {
            println!("{} is {}", exchange, 
                if connected { "connected" } else { "disconnected" });
        }
        OrderbookEvent::Snapshot(orderbook) => {
            println!("Orderbook: {}", orderbook.symbol);
        }
        OrderbookEvent::Error { error, .. } => {
            eprintln!("Error: {}", error);
        }
        _ => {}
    }
}
```

### Use Your Own Channel

```rust
use tokio::sync::mpsc;

let (sender, receiver) = mpsc::channel(10000);
let mut manager = OrderbookStreamManager::new(config, sender)?;
// Now use `receiver` however you want
```

### Multiple Consumers

```rust
use tokio::sync::broadcast;

// Create broadcast channel
let (tx, _) = broadcast::channel(1000);

// Multiple receivers
let mut consumer1 = tx.subscribe();
let mut consumer2 = tx.subscribe();
let mut consumer3 = tx.subscribe();

// Each consumer gets all events
```

## Common Patterns

### Filter by Symbol

```rust
while let Some(event) = receiver.recv().await {
    if let Some(symbol) = event.symbol() {
        if symbol == "BTCUSDT" {
            // Process only BTC events
        }
    }
}
```

### Filter by Exchange

```rust
while let Some(event) = receiver.recv().await {
    if event.exchange_type() == Some(ExchangeType::Bybit) {
        // Process only Bybit events
    }
}
```

### Track Best Prices

```rust
let mut best_prices = HashMap::new();

while let Some(event) = receiver.recv().await {
    if let OrderbookEvent::Snapshot(ob) = event {
        if let Some((bid, _)) = ob.get_best_bid() {
            if let Some((ask, _)) = ob.get_best_ask() {
                let mid = (bid + ask) / 2.0;
                best_prices.insert(ob.symbol.clone(), mid);
                println!("{}: ${}", ob.symbol, mid);
            }
        }
    }
}
```

## Configuration Options

```rust
StreamConfig::new()
    .with_exchanges(vec![...])              // Required: exchanges to connect to
    .with_symbols(vec![...])                // Required: symbols to subscribe to
    .with_connections_per_exchange(2)      // Optional: load balancing
    .with_channel_buffer_size(10000)       // Optional: channel buffer size
    .with_auto_reconnect(true)             // Optional: auto-reconnect on disconnect
    .with_raw_updates(false)               // Optional: send raw vs processed data
```

## Troubleshooting

### Channel Full

If you see dropped events, increase buffer size:

```rust
.with_channel_buffer_size(50000)
```

### Slow Processing

Process events in separate tasks:

```rust
tokio::spawn(async move {
    while let Some(event) = receiver.recv().await {
        tokio::spawn(async move {
            // Process event
        });
    }
});
```

### Connection Issues

Enable auto-reconnect and handle connection events:

```rust
.with_auto_reconnect(true)

// In your event loop:
OrderbookEvent::ConnectionStatus { connected, .. } => {
    if !connected {
        // Handle disconnection
    }
}
```

## Full Examples

Check out the `examples/` directory for complete, runnable examples:

- `basic_usage.rs` - Complete basic example
- `custom_channel.rs` - Using custom channels
- `multi_consumer.rs` - Multiple consumers
- `integration_example.rs` - Integration with existing code

## Learn More

- [Full API Documentation](README.md)
- [Integration Guide](INTEGRATION.md)
- [Examples](examples/README.md)

## Need Help?

- Check the examples
- Read the integration guide
- Open an issue on GitHub

Happy streaming! 🚀

