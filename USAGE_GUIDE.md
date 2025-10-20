## Tentacle Usage Guide

This guide shows you how to use Tentacle in your projects with real, working examples.

## Quick Start

### 1. Basic Setup

```rust
use tentacle::{
    ExchangeType, OrderbookEvent, ChannelAdapter,
    public_client::{
        bybit::exchange::BybitExchange,
        traits::Exchange,
    },
};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create a channel for orderbook events
    let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(1000);
    
    // Create adapter for the exchange
    let adapter = ChannelAdapter::new(
        ExchangeType::Bybit,
        sender,
        true, // maintain local orderbooks
    );
    
    // Initialize exchange with adapter
    let mut exchange = BybitExchange::new()
        .init_public_clients(1, Some(adapter));
    
    // Start in background
    tokio::spawn(async move {
        exchange.initialization().await.unwrap();
        exchange.subscribe_market_data(&["BTCUSDT".to_string()]).await.unwrap();
    });
    
    // Process events
    while let Some(event) = receiver.recv().await {
        match event {
            OrderbookEvent::Snapshot(ob) => {
                println!("Price: {:?}", ob.get_best_bid());
            }
            _ => {}
        }
    }
    
    Ok(())
}
```

### 2. Multiple Exchanges

```rust
// Create one channel
let (sender, mut receiver) = mpsc::channel::<OrderbookEvent>(5000);

// Setup multiple exchanges with same channel
let bybit_adapter = ChannelAdapter::new(ExchangeType::Bybit, sender.clone(), true);
let mut bybit = BybitExchange::new().init_public_clients(2, Some(bybit_adapter));

let okx_adapter = ChannelAdapter::new(ExchangeType::Okx, sender.clone(), true);
let mut okx = OkxExchange::new().init_public_clients(2, Some(okx_adapter));

// Start both
tokio::spawn(async move {
    bybit.initialization().await.unwrap();
    bybit.subscribe_market_data(&["BTCUSDT".to_string()]).await.unwrap();
});

tokio::spawn(async move {
    okx.initialization().await.unwrap();
    okx.subscribe_market_data(&["BTC-USDT".to_string()]).await.unwrap();
});

// Receive from all exchanges on one channel
while let Some(event) = receiver.recv().await {
    // Process event from any exchange
}
```

### 3. Event Types

```rust
while let Some(event) = receiver.recv().await {
    match event {
        // Connection established/lost
        OrderbookEvent::ConnectionStatus { exchange, connected, message } => {
            println!("{} is {}", exchange, if connected { "connected" } else { "disconnected" });
        }
        
        // Subscription confirmed
        OrderbookEvent::SubscriptionConfirmed { exchange, symbols } => {
            println!("{} subscribed to {:?}", exchange, symbols);
        }
        
        // Raw orderbook update
        OrderbookEvent::Update(update) => {
            println!("Update: {} bids, {} asks", update.bids.len(), update.asks.len());
        }
        
        // Processed orderbook snapshot
        OrderbookEvent::Snapshot(orderbook) => {
            if let Some((price, amount)) = orderbook.get_best_bid() {
                println!("Best bid: {} @ {}", amount, price);
            }
        }
        
        // Errors
        OrderbookEvent::Error { exchange, symbol, error } => {
            eprintln!("Error on {}: {}", exchange, error);
        }
        
        // Heartbeats
        OrderbookEvent::Heartbeat { .. } => {
            // Connection is alive
        }
    }
}
```

## Examples

Run the provided examples:

```bash
# Complete production-ready example
cargo run --example complete_usage

# Simple real-time price monitor
cargo run --example simple_realtime

# Arbitrage detector
cargo run --example arbitrage_detector

# Original framework examples
cargo run --example basic_usage
cargo run --example multi_consumer
```

## Configuration Options

### Channel Buffer Size

```rust
// Small buffer for low-frequency data
let (sender, receiver) = mpsc::channel::<OrderbookEvent>(100);

// Large buffer for high-frequency trading
let (sender, receiver) = mpsc::channel::<OrderbookEvent>(50000);
```

### Number of Connections

```rust
// Single connection (simple)
.init_public_clients(1, Some(adapter))

// Multiple connections for load balancing
.init_public_clients(4, Some(adapter))
```

### Local Orderbook Maintenance

```rust
// Maintain local orderbooks (recommended)
let adapter = ChannelAdapter::new(exchange, sender, true);

// Don't maintain (raw updates only)
let adapter = ChannelAdapter::new(exchange, sender, false);
```

## Best Practices

### 1. Error Handling

```rust
tokio::spawn(async move {
    if let Err(e) = exchange.initialization().await {
        eprintln!("Init error: {}", e);
        return;
    }
    
    if let Err(e) = exchange.subscribe_market_data(&symbols).await {
        eprintln!("Subscribe error: {}", e);
    }
});
```

### 2. Graceful Shutdown

```rust
use tokio::signal;

// Setup signal handler
tokio::spawn(async move {
    signal::ctrl_c().await.unwrap();
    println!("Shutting down...");
    // Channel will close when sender is dropped
});
```

### 3. Performance Monitoring

```rust
let mut event_count = 0;
let mut last_print = std::time::Instant::now();

while let Some(event) = receiver.recv().await {
    event_count += 1;
    
    if last_print.elapsed().as_secs() >= 1 {
        println!("Events/sec: {}", event_count);
        event_count = 0;
        last_print = std::time::Instant::now();
    }
    
    // Process event...
}
```

### 4. Symbol Formatting

Different exchanges use different symbol formats:

```rust
// Bybit: BTCUSDT
bybit.subscribe_market_data(&["BTCUSDT".to_string()]).await?;

// OKX: BTC-USDT (with dash)
okx.subscribe_market_data(&["BTC-USDT".to_string()]).await?;

// Bitget: varies by market type
bitget.subscribe_market_data(&["BTCUSDT".to_string()]).await?;
```

## Common Patterns

### Price Tracking

```rust
let mut prices: HashMap<String, f64> = HashMap::new();

while let Some(event) = receiver.recv().await {
    if let OrderbookEvent::Snapshot(ob) = event {
        if let (Some((bid, _)), Some((ask, _))) = (ob.get_best_bid(), ob.get_best_ask()) {
            let mid = (bid + ask) / 2.0;
            let key = format!("{}:{}", ob.exchange_type, ob.symbol);
            prices.insert(key, mid);
        }
    }
}
```

### Spread Monitoring

```rust
if let (Some((bid, _)), Some((ask, _))) = (ob.get_best_bid(), ob.get_best_ask()) {
    let spread = ask - bid;
    let spread_bps = (spread / ask) * 10000.0;
    println!("Spread: {:.2} bps", spread_bps);
}
```

### Multi-Symbol Processing

```rust
let symbols = vec!["BTCUSDT", "ETHUSDT", "SOLUSDT"];

for symbol in &symbols {
    exchange.subscribe_market_data(&[symbol.to_string()]).await?;
}
```

## Troubleshooting

### Channel Full

If events are being dropped:

```rust
// Increase buffer size
let (sender, receiver) = mpsc::channel::<OrderbookEvent>(50000);

// Or use try_send to detect full channel
if let Err(e) = sender.try_send(event) {
    eprintln!("Channel full: {}", e);
}
```

### Connection Issues

```rust
OrderbookEvent::ConnectionStatus { connected, message, .. } => {
    if !connected {
        eprintln!("Lost connection: {}", message);
        // Reconnection is automatic
    }
}
```

### High CPU Usage

```rust
// Process events in separate tasks
tokio::spawn(async move {
    while let Some(event) = receiver.recv().await {
        // Heavy processing here
    }
});
```

## Architecture

```
Your Application
    │
    └─► Channel Receiver
         ↑
         │ OrderbookEvent stream
         │
    ChannelAdapter
         ↑
         │
    Exchange WebSocket Client
         ↑
         │
    Exchange API (Bybit/OKX/Bitget)
```

## Support

- Check `examples/` for complete working code
- See `API_REFERENCE.md` for detailed API docs
- Read `INTEGRATION.md` for advanced integration

## License

MIT

