# How to Use Tentacle in Your Project

## Step 1: Add Tentacle as a Dependency

In your project's `Cargo.toml`:

### Option A: From Local Path

```toml
[dependencies]
tentacle = { path = "../Tentacle" }
tokio = { version = "1.28", features = ["full"] }
```

### Option B: From Git Repository

```toml
[dependencies]
tentacle = { git = "https://github.com/yourusername/Tentacle" }
tokio = { version = "1.28", features = ["full"] }
```

### Option C: From Git with Specific Branch/Tag

```toml
[dependencies]
tentacle = { git = "https://github.com/yourusername/Tentacle", branch = "main" }
# Or
tentacle = { git = "https://github.com/yourusername/Tentacle", tag = "v0.1.0" }
```

### Option D: From crates.io (when published)

```toml
[dependencies]
tentacle = "0.1"
tokio = { version = "1.28", features = ["full"] }
```

## Step 2: Use in Your Code

### Simple Example (3 Lines!)

```rust
use tentacle::{ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Configure
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit, ExchangeType::OKX])
        .with_symbols(vec!["BTC".to_string(), "ETH".to_string()]);

    // 2. Create manager and receiver
    let (mut manager, mut receiver) = 
        OrderbookStreamManager::create_with_channel(config)?;

    // 3. Start and consume events
    tokio::spawn(async move { manager.start().await });
    
    while let Some(event) = receiver.recv().await {
        match event {
            OrderbookEvent::Snapshot(ob) => {
                if let (Some((bid, _)), Some((ask, _))) = 
                    (ob.get_best_bid(), ob.get_best_ask()) {
                    println!("{} {}: bid=${:.2}, ask=${:.2}", 
                        ob.exchange_type, ob.symbol, bid, ask);
                }
            }
            _ => {}
        }
    }

    Ok(())
}
```

## Step 3: Run Your Project

```bash
cargo run
```

That's it! Your project is now receiving real-time orderbook data! 🎉

---

## Complete Project Structure

Your project structure would look like:

```
your-project/
├── Cargo.toml              # Add tentacle dependency here
├── src/
│   └── main.rs             # Use tentacle here
└── ../Tentacle/            # Tentacle library (if using local path)
```

## Full Working Example Project

Create a new project to use Tentacle:

```bash
# Create new project
cargo new my-trading-bot
cd my-trading-bot

# Edit Cargo.toml
cat >> Cargo.toml << 'EOF'
tentacle = { path = "../Tentacle" }
tokio = { version = "1.28", features = ["full"] }
EOF

# Create src/main.rs
cat > src/main.rs << 'EOF'
use tentacle::{ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting trading bot...");

    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit])
        .with_symbols(vec!["BTC".to_string()]);

    let (mut manager, mut receiver) = 
        OrderbookStreamManager::create_with_channel(config)?;

    tokio::spawn(async move { manager.start().await });

    while let Some(event) = receiver.recv().await {
        if let OrderbookEvent::Snapshot(ob) = event {
            if let (Some((bid, _)), Some((ask, _))) = 
                (ob.get_best_bid(), ob.get_best_ask()) {
                let mid = (bid + ask) / 2.0;
                println!("BTC: ${:.2}", mid);
            }
        }
    }

    Ok(())
}
EOF

# Run it!
cargo run
```

## Advanced Usage Patterns

### Pattern 1: Custom Channel

```rust
use tokio::sync::mpsc;

let (sender, receiver) = mpsc::channel(5000);
let mut manager = OrderbookStreamManager::new(config, sender)?;
// Now you control both sender and receiver
```

### Pattern 2: Multiple Consumers

```rust
use tokio::sync::broadcast;

let (broadcast_tx, _) = broadcast::channel(1000);
let (mpsc_tx, mut mpsc_rx) = tokio::sync::mpsc::channel(1000);

// Bridge mpsc → broadcast
tokio::spawn(async move {
    while let Some(event) = mpsc_rx.recv().await {
        let _ = broadcast_tx.send(event);
    }
});

let manager = OrderbookStreamManager::new(config, mpsc_tx)?;

// Multiple consumers
let mut consumer1 = broadcast_tx.subscribe();
let mut consumer2 = broadcast_tx.subscribe();
```

### Pattern 3: Using ChannelAdapter Directly

```rust
use tentacle::{ChannelAdapter, ExchangeType};
use tentacle::public_client::{bybit::exchange::BybitExchange, traits::Exchange};

let (sender, receiver) = tokio::sync::mpsc::channel(1000);

let adapter = ChannelAdapter::new(ExchangeType::Bybit, sender, true);
let mut exchange = BybitExchange::new().init_public_clients(1, Some(adapter));

tokio::spawn(async move {
    exchange.initialization().await.unwrap();
    exchange.subscribe_market_data(&["BTCUSDT".to_string()]).await.unwrap();
});

// Receive events
while let Some(event) = receiver.recv().await {
    // Process...
}
```

## What You Can Import from Tentacle

```rust
use tentacle::{
    // Main API
    OrderbookStreamManager,
    StreamConfig,
    OrderbookEvent,
    
    // Types
    LocalOrderbook,
    OrderbookLevel,
    OrderbookUpdate,
    UpdateType,
    ExchangeType,
    TokenPair,
    
    // Integration
    ChannelAdapter,
    ChannelSupport,
    
    // Error
    Error,
    
    // If you need direct exchange access
    public_client::{
        bybit::exchange::BybitExchange,
        okx::exchange::OkxExchange,
        bitget::exchange::BitgetExchange,
        traits::Exchange,
    },
};
```

## Minimal Project Example

`Cargo.toml`:
```toml
[package]
name = "my-bot"
version = "0.1.0"
edition = "2021"

[dependencies]
tentacle = { path = "../Tentacle" }
tokio = { version = "1.28", features = ["full"] }
```

`src/main.rs`:
```rust
use tentacle::{ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Bybit])
        .with_symbols(vec!["BTC".to_string()]);

    let (mut manager, mut receiver) = 
        OrderbookStreamManager::create_with_channel(config)?;

    tokio::spawn(async move { manager.start().await });

    while let Some(event) = receiver.recv().await {
        println!("Event: {:?}", event);
    }

    Ok(())
}
```

Run: `cargo run`

---

## Publishing to crates.io (Optional)

If you want others to use your library easily:

```bash
# Login to crates.io
cargo login

# Publish
cd /Users/a8888/project/Tentacle
cargo publish
```

Then users can simply:

```toml
[dependencies]
tentacle = "0.1"
```

---

## Example Projects Using Tentacle

### Trading Bot
```rust
// Monitor prices and execute trades
while let Some(event) = receiver.recv().await {
    if let OrderbookEvent::Snapshot(ob) = event {
        if should_trade(&ob) {
            execute_trade(&ob).await;
        }
    }
}
```

### Arbitrage Detector
```rust
// Compare prices across exchanges
let mut prices = HashMap::new();
while let Some(event) = receiver.recv().await {
    if let OrderbookEvent::Snapshot(ob) = event {
        prices.insert((ob.exchange_type, ob.symbol.clone()), ob);
        check_arbitrage(&prices);
    }
}
```

### Price Dashboard
```rust
// Display real-time prices
while let Some(event) = receiver.recv().await {
    if let OrderbookEvent::Snapshot(ob) = event {
        update_ui(ob);
    }
}
```

---

**That's all you need!** Just add the dependency and start receiving orderbook data. 🚀

