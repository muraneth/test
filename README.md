# 🐙 Tentacle

A high-performance Rust library for streaming real-time orderbook data from multiple cryptocurrency exchanges.

## Overview

Tentacle is designed as a base module that other Rust projects can include to get real-time orderbook data flow from various cryptocurrency exchanges. It uses a channel-based architecture that allows external projects to receive and process orderbook updates in real-time.

### Supported Exchanges

- ✅ Bybit
- ✅ OKX
- ✅ Bitget
- ✅ Hyperliquid
- ✅ Lighter (zkLighter)
- 🚧 Binance (coming soon)

## Features

- **Channel-based streaming**: Clean API using Tokio channels for data flow
- **Multi-exchange support**: Connect to multiple exchanges simultaneously
- **Automatic reconnection**: Robust connection management with auto-reconnect
- **Local orderbook maintenance**: Optional local orderbook state management
- **Flexible configuration**: Highly configurable streaming options
- **Multiple consumers**: Support for broadcast to multiple consumers
- **Event-driven**: Rich event types for all orderbook updates

## Installation

Add this to your `Cargo.toml`:

```toml
[dependencies]
tentacle = { git = "https://github.com/yourusername/tentacle" }
tokio = { version = "1.28", features = ["full"] }
```

## Quick Start

### Basic Usage

```rust
use tentacle::{
    ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Create configuration
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit, ExchangeType::Okx])
        .with_symbols(vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()])
        .with_channel_buffer_size(10000);

    // 2. Create manager and receiver
    let (mut manager, mut receiver) = 
        OrderbookStreamManager::create_with_channel(config)?;

    // 3. Start streaming
    tokio::spawn(async move {
        manager.start().await.unwrap();
    });

    // 4. Consume events
    while let Some(event) = receiver.recv().await {
        match event {
            OrderbookEvent::Snapshot(orderbook) => {
                println!("Orderbook: {} - {}", 
                    orderbook.exchange_type, 
                    orderbook.symbol
                );
                if let Some((price, amount)) = orderbook.get_best_bid() {
                    println!("Best Bid: {} @ {}", amount, price);
                }
            }
            OrderbookEvent::Error { exchange, error, .. } => {
                eprintln!("Error on {}: {}", exchange, error);
            }
            _ => {}
        }
    }

    Ok(())
}
```

### Using Custom Channel

```rust
use tokio::sync::mpsc;
use tentacle::{OrderbookEvent, OrderbookStreamManager, StreamConfig};

// Create your own channel
let (sender, receiver) = mpsc::channel::<OrderbookEvent>(5000);

// Pass the sender to Tentacle
let config = StreamConfig::new()
    .with_exchanges(vec![ExchangeType::Bybit])
    .with_symbols(vec!["BTCUSDT".to_string()]);

let mut manager = OrderbookStreamManager::new(config, sender)?;
manager.start().await?;

// Use your receiver to consume events
// ...
```

## API Documentation

### `StreamConfig`

Configuration builder for orderbook streaming.

#### Methods

- `new()` - Create default configuration
- `with_exchanges(exchanges: Vec<ExchangeType>)` - Set exchanges to connect to
- `with_symbols(symbols: Vec<String>)` - Set symbols to subscribe to
- `with_connections_per_exchange(count: usize)` - Set number of connections per exchange
- `with_channel_buffer_size(size: usize)` - Set channel buffer size
- `with_auto_reconnect(enabled: bool)` - Enable/disable auto-reconnection
- `with_raw_updates(enabled: bool)` - Send raw updates vs processed snapshots

#### Example

```rust
let config = StreamConfig::new()
    .with_exchanges(vec![ExchangeType::Bybit])
    .with_symbols(vec!["BTCUSDT".to_string()])
    .with_connections_per_exchange(2)
    .with_channel_buffer_size(10000)
    .with_auto_reconnect(true);
```

### `OrderbookStreamManager`

Main manager for orderbook streaming.

#### Methods

- `new(config: StreamConfig, sender: mpsc::Sender<OrderbookEvent>)` - Create with custom sender
- `create_with_channel(config: StreamConfig)` - Create with new channel
- `start(&mut self)` - Start streaming
- `stop(&mut self)` - Stop streaming
- `is_running(&self)` - Check if streaming
- `get_orderbook_snapshot(exchange, symbol)` - Get current orderbook state
- `get_all_snapshots()` - Get all current orderbook states

### `OrderbookEvent`

Events sent through the channel.

#### Variants

- `Update(OrderbookUpdate)` - Raw orderbook update from exchange
- `Snapshot(LocalOrderbook)` - Processed orderbook snapshot
- `ConnectionStatus { exchange, connected, message }` - Connection status change
- `SubscriptionConfirmed { exchange, symbols }` - Subscription confirmed
- `Error { exchange, symbol, error }` - Error occurred
- `Heartbeat { exchange, timestamp }` - Heartbeat/keepalive

### `LocalOrderbook`

Maintained local orderbook state.

#### Methods

- `get_best_bid()` - Get best bid (price, amount)
- `get_best_ask()` - Get best ask (price, amount)
- `is_valid()` - Check if orderbook is valid
- `apply_update(update)` - Apply an update to the orderbook

## Examples

See the `examples/` directory for complete examples:

- [`basic_usage.rs`](examples/basic_usage.rs) - Basic streaming usage
- [`custom_channel.rs`](examples/custom_channel.rs) - Using custom channels
- [`multi_consumer.rs`](examples/multi_consumer.rs) - Multiple consumers with broadcast

Run an example:

```bash
cargo run --example basic_usage
cargo run --example custom_channel
cargo run --example multi_consumer
```

## Architecture

```
┌─────────────────────┐
│  Your Application   │
│                     │
│  ┌───────────────┐  │
│  │   Receiver    │◄─┼─── OrderbookEvent stream
│  └───────────────┘  │
└─────────────────────┘
         ▲
         │ Channel
         │
┌────────┴────────────┐
│     Tentacle        │
│                     │
│  OrderbookStream    │
│     Manager         │
│                     │
│  ┌─────┬─────┬────┐ │
│  │Bybit│ OKX │Etc │ │
│  └─────┴─────┴────┘ │
└─────────────────────┘
         ▲
         │ WebSocket
         │
┌────────┴────────────┐
│   Exchanges         │
└─────────────────────┘
```

## Advanced Usage

### Multiple Consumers with Broadcast Channel

```rust
use tokio::sync::broadcast;

// Create broadcast channel
let (broadcast_tx, _) = broadcast::channel::<OrderbookEvent>(1000);

// Create mpsc channel for Tentacle
let (mpsc_tx, mut mpsc_rx) = tokio::sync::mpsc::channel(1000);

// Bridge: forward from mpsc to broadcast
tokio::spawn(async move {
    while let Some(event) = mpsc_rx.recv().await {
        let _ = broadcast_tx.send(event);
    }
});

// Create manager with mpsc sender
let mut manager = OrderbookStreamManager::new(config, mpsc_tx)?;

// Multiple consumers can now subscribe to broadcast_tx
let mut consumer1 = broadcast_tx.subscribe();
let mut consumer2 = broadcast_tx.subscribe();
```

### Filtering Events

```rust
while let Some(event) = receiver.recv().await {
    // Only process BTC orderbooks
    if let Some(symbol) = event.symbol() {
        if symbol.contains("BTC") {
            // Process BTC event
        }
    }
    
    // Only process specific exchange
    if event.exchange_type() == Some(ExchangeType::Bybit) {
        // Process Bybit event
    }
}
```

### Error Handling

```rust
while let Some(event) = receiver.recv().await {
    match event {
        OrderbookEvent::Error { exchange, symbol, error } => {
            eprintln!("Error on {}: {}", exchange, error);
            if let Some(sym) = symbol {
                eprintln!("Symbol affected: {}", sym);
            }
            // Handle error (retry, alert, etc.)
        }
        OrderbookEvent::ConnectionStatus { exchange, connected, .. } => {
            if !connected {
                // Handle disconnection
                eprintln!("Disconnected from {}", exchange);
            }
        }
        _ => {}
    }
}
```

## Performance Considerations

- **Buffer Size**: Set `channel_buffer_size` based on your processing speed. Too small and you'll lose events; too large and you'll use more memory.
- **Connections**: Use `connections_per_exchange` to distribute symbols across multiple WebSocket connections for better throughput.
- **Processing**: Process events quickly or spawn tasks to avoid blocking the receiver.

## Error Types

All errors use the `tentacle::Error` enum:

- `ConnectionFailed(String)` - Connection failed
- `SubscriptionFailed(String)` - Subscription failed
- `MessageParsingFailed(String)` - Message parsing failed
- `InvalidParameters(String)` - Invalid configuration
- `ChannelClosed(String)` - Channel closed unexpectedly
- And more...

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## License

MIT License - see LICENSE file for details.

## Support

For questions or issues, please open an issue on GitHub.

---

Built with ❤️ and 🦀 Rust
