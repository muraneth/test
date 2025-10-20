# Tentacle API Reference

Complete API reference for the Tentacle orderbook streaming library.

## Public API

Everything you need is re-exported from the root module:

```rust
use tentacle::{
    // Main types
    OrderbookStreamManager,
    StreamConfig,
    OrderbookEvent,
    
    // Data types
    LocalOrderbook,
    OrderbookLevel,
    OrderbookUpdate,
    UpdateType,
    ExchangeType,
    
    // Integration helpers
    ChannelAdapter,
    ChannelSupport,
    
    // Error type
    Error,
};
```

---

## Core Types

### `StreamConfig`

Configuration builder for orderbook streaming.

#### Constructor

```rust
pub fn new() -> Self
```

Creates a default configuration.

#### Methods

```rust
pub fn with_exchanges(self, exchanges: Vec<ExchangeType>) -> Self
```
Set which exchanges to connect to. **Required.**

```rust
pub fn with_symbols(self, symbols: Vec<String>) -> Self
```
Set which symbols to subscribe to. **Required.**

```rust
pub fn with_connections_per_exchange(self, count: usize) -> Self
```
Set number of WebSocket connections per exchange for load balancing. Default: `1`.

```rust
pub fn with_channel_buffer_size(self, size: usize) -> Self
```
Set the channel buffer size. Default: `10000`.

```rust
pub fn with_auto_reconnect(self, enabled: bool) -> Self
```
Enable/disable automatic reconnection. Default: `true`.

```rust
pub fn with_raw_updates(self, enabled: bool) -> Self
```
Send raw updates vs processed snapshots. Default: `false` (send snapshots).

```rust
pub fn validate(&self) -> Result<(), String>
```
Validate the configuration. Called automatically by `OrderbookStreamManager::new()`.

#### Example

```rust
let config = StreamConfig::new()
    .with_exchanges(vec![ExchangeType::Bybit, ExchangeType::Okx])
    .with_symbols(vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()])
    .with_connections_per_exchange(2)
    .with_channel_buffer_size(20000);
```

---

### `OrderbookStreamManager`

Main manager for orderbook streaming.

#### Constructors

```rust
pub fn new(
    config: StreamConfig,
    sender: mpsc::Sender<OrderbookEvent>
) -> Result<Self, Error>
```
Create a new manager with a user-provided channel sender.

```rust
pub fn create_with_channel(
    config: StreamConfig
) -> Result<(Self, mpsc::Receiver<OrderbookEvent>), Error>
```
Convenience method that creates both the manager and receiver.

#### Methods

```rust
pub async fn start(&mut self) -> Result<(), Error>
```
Start streaming orderbook data. Connects to exchanges and begins sending events.

```rust
pub async fn stop(&mut self) -> Result<(), Error>
```
Stop streaming and close all connections.

```rust
pub async fn is_running(&self) -> bool
```
Check if the stream is currently running.

```rust
pub async fn get_orderbook_snapshot(
    &self,
    exchange: ExchangeType,
    symbol: &str
) -> Option<LocalOrderbook>
```
Get a snapshot of a specific orderbook.

```rust
pub async fn get_all_snapshots(&self) -> HashMap<String, LocalOrderbook>
```
Get all current orderbook snapshots.

```rust
pub fn config(&self) -> &StreamConfig
```
Get a reference to the configuration.

#### Example

```rust
// Method 1: Convenient
let (mut manager, receiver) = OrderbookStreamManager::create_with_channel(config)?;
manager.start().await?;

// Method 2: Custom channel
let (sender, receiver) = mpsc::channel(1000);
let mut manager = OrderbookStreamManager::new(config, sender)?;
manager.start().await?;
```

---

### `OrderbookEvent`

Events sent through the channel.

#### Variants

```rust
Update(OrderbookUpdate)
```
Raw orderbook update from exchange.

```rust
Snapshot(LocalOrderbook)
```
Processed orderbook snapshot with best bid/ask.

```rust
ConnectionStatus {
    exchange: ExchangeType,
    connected: bool,
    message: String,
}
```
Connection status change.

```rust
SubscriptionConfirmed {
    exchange: ExchangeType,
    symbols: Vec<String>,
}
```
Subscription confirmed.

```rust
Error {
    exchange: ExchangeType,
    symbol: Option<String>,
    error: String,
}
```
Error occurred.

```rust
Heartbeat {
    exchange: ExchangeType,
    timestamp: u64,
}
```
Heartbeat/keepalive signal.

#### Methods

```rust
pub fn exchange_type(&self) -> Option<ExchangeType>
```
Get the exchange type for this event.

```rust
pub fn symbol(&self) -> Option<&str>
```
Get the symbol for this event, if applicable.

#### Example

```rust
match event {
    OrderbookEvent::Snapshot(orderbook) => {
        println!("Got snapshot for {}", orderbook.symbol);
    }
    OrderbookEvent::Error { exchange, error, .. } => {
        eprintln!("Error on {}: {}", exchange, error);
    }
    _ => {}
}
```

---

### `LocalOrderbook`

Maintained local orderbook state.

#### Fields

```rust
pub exchange_type: ExchangeType
pub symbol: String
pub inst_id: String
pub bids: [Option<OrderbookLevel>; 1]
pub asks: [Option<OrderbookLevel>; 1]
pub last_update_exchange_timestamp: u64
pub last_update_local_timestamp_micros: u64
pub last_update_id: Option<u64>
pub is_initialized: bool
```

#### Methods

```rust
pub fn new(
    exchange_type: ExchangeType,
    symbol: String,
    inst_id: String
) -> Self
```
Create a new empty orderbook.

```rust
pub fn apply_update(&mut self, update: OrderbookUpdate) -> Result<(), String>
```
Apply an update to the orderbook.

```rust
pub fn get_best_bid(&self) -> Option<(f64, f64)>
```
Get best bid as `(price, amount)`.

```rust
pub fn get_best_ask(&self) -> Option<(f64, f64)>
```
Get best ask as `(price, amount)`.

```rust
pub fn is_valid(&self) -> bool
```
Check if orderbook is valid (has both bid and ask, is initialized).

#### Example

```rust
if let OrderbookEvent::Snapshot(orderbook) = event {
    if orderbook.is_valid() {
        if let Some((bid_price, bid_amount)) = orderbook.get_best_bid() {
            println!("Best Bid: {} @ {}", bid_amount, bid_price);
        }
        if let Some((ask_price, ask_amount)) = orderbook.get_best_ask() {
            println!("Best Ask: {} @ {}", ask_amount, ask_price);
        }
    }
}
```

---

### `OrderbookUpdate`

Raw orderbook update from exchange.

#### Fields

```rust
pub exchange_type: ExchangeType
pub base_symbol: String
pub inst_id: String
pub update_type: UpdateType
pub bids: Vec<OrderbookLevel>
pub asks: Vec<OrderbookLevel>
pub exchange_timestamp: u64
pub local_timestamp_micros: u64
pub metadata: ExchangeMetadata
```

#### Constructor

```rust
pub fn new(
    exchange_type: ExchangeType,
    base_symbol: String,
    inst_id: String,
    update_type: UpdateType,
    bids: Vec<OrderbookLevel>,
    asks: Vec<OrderbookLevel>,
    timestamp: u64,
    local_timestamp_micros: u64,
) -> Self
```

---

### `OrderbookLevel`

Single price level in an orderbook.

#### Fields

```rust
pub price: f64
pub amount: f64
```

#### Methods

```rust
pub fn new(price: f64, amount: f64) -> Self
```

```rust
pub fn is_empty(&self) -> bool
```
Returns true if amount is 0.

---

### `ExchangeType`

Supported exchanges.

#### Variants

```rust
Bybit
Okx
Bitget
Binance
```

#### Example

```rust
let exchange = ExchangeType::Bybit;
println!("Exchange: {}", exchange); // "Bybit"
```

---

### `UpdateType`

Type of orderbook update.

#### Variants

```rust
Snapshot  // Full orderbook snapshot
Delta     // Incremental update
```

---

## Integration Helpers

### `ChannelAdapter`

Helper to bridge existing exchange clients with channel-based streaming.

#### Constructor

```rust
pub fn new(
    exchange: ExchangeType,
    sender: mpsc::Sender<OrderbookEvent>,
    maintain_local: bool,
) -> Self
```

#### Methods

```rust
pub async fn send_connection_status(&self, connected: bool, message: String)
```
Send a connection status event.

```rust
pub async fn send_subscription_confirmed(&self, symbols: Vec<String>)
```
Send a subscription confirmation event.

```rust
pub async fn send_error(&self, symbol: Option<String>, error: String)
```
Send an error event.

```rust
pub async fn send_heartbeat(&self, timestamp: u64)
```
Send a heartbeat event.

```rust
pub async fn process_update(&self, update: OrderbookUpdate) -> Result<(), Error>
```
Process an orderbook update. Updates local orderbook and sends events.

```rust
pub async fn get_orderbook(&self, symbol: &str) -> Option<LocalOrderbook>
```
Get a snapshot of a specific orderbook.

```rust
pub async fn initialize_orderbooks(&self, symbols: &[String])
```
Initialize orderbooks for given symbols.

#### Example

```rust
// In your WebSocket client
let adapter = ChannelAdapter::new(ExchangeType::Bybit, sender, true);

// On connect
adapter.send_connection_status(true, "Connected".to_string()).await;

// On orderbook data
adapter.process_update(orderbook_update).await?;

// On error
adapter.send_error(Some(symbol), error_msg).await;
```

---

### `ChannelSupport`

Trait for adding channel support to exchange clients.

```rust
pub trait ChannelSupport {
    fn set_adapter(&mut self, adapter: ChannelAdapter);
    fn adapter(&self) -> Option<&ChannelAdapter>;
    fn adapter_mut(&mut self) -> Option<&mut ChannelAdapter>;
}
```

---

## Error Types

### `Error`

Main error enum for the library.

#### Variants

- `ConnectionFailed(String)` - Connection failed
- `AuthenticationFailed(String)` - Authentication failed
- `SubscriptionFailed(String)` - Subscription failed
- `MessageParsingFailed(String)` - Message parsing failed
- `ConnectionClosed(String)` - Connection closed
- `OrderFailed(String)` - Order failed
- `InvalidConnectionIndex` - Invalid connection index
- `UnsupportedExchange(String)` - Unsupported exchange
- `NetworkError(String)` - Network error
- `DeserializationError(String)` - Deserialization error
- `SerializationError(String)` - Serialization error
- `InvalidParameters(String)` - Invalid parameters
- `Timeout(String)` - Timeout
- `RateLimitExceeded` - Rate limit exceeded
- `InsufficientFunds` - Insufficient funds
- `PermissionDenied` - Permission denied
- `ApiError(String)` - API error
- `ParseError(String)` - Parse error
- `DatabaseError(String)` - Database error
- `BizError(String)` - Business logic error

#### Implementations

Implements:
- `std::fmt::Display`
- `std::error::Error`
- `From<reqwest::Error>`
- `From<sqlx::Error>` (if `database` feature enabled)

---

## Common Patterns

### Basic Usage

```rust
let config = StreamConfig::new()
    .with_exchanges(vec![ExchangeType::Bybit])
    .with_symbols(vec!["BTCUSDT".to_string()]);

let (mut manager, mut receiver) = 
    OrderbookStreamManager::create_with_channel(config)?;

tokio::spawn(async move { manager.start().await });

while let Some(event) = receiver.recv().await {
    // Process events
}
```

### Filter by Exchange

```rust
while let Some(event) = receiver.recv().await {
    if event.exchange_type() == Some(ExchangeType::Bybit) {
        // Process Bybit events only
    }
}
```

### Filter by Symbol

```rust
while let Some(event) = receiver.recv().await {
    if let Some(symbol) = event.symbol() {
        if symbol == "BTCUSDT" {
            // Process BTC events only
        }
    }
}
```

### Multiple Consumers

```rust
use tokio::sync::broadcast;

let (broadcast_tx, _) = broadcast::channel(1000);
let (mpsc_tx, mut mpsc_rx) = tokio::sync::mpsc::channel(1000);

tokio::spawn(async move {
    while let Some(event) = mpsc_rx.recv().await {
        let _ = broadcast_tx.send(event);
    }
});

let manager = OrderbookStreamManager::new(config, mpsc_tx)?;

let consumer1 = broadcast_tx.subscribe();
let consumer2 = broadcast_tx.subscribe();
```

---

## Type Conversions

All events implement `Clone`, `Debug`, and `Serialize`/`Deserialize` where appropriate.

---

## Feature Flags

```toml
[dependencies]
tentacle = { version = "0.1", features = ["database"] }
```

- `database` - Enable `sqlx` integration for database error conversions

---

## Version

Current version: **0.1.0**

---

For more information, see:
- [README.md](README.md) - Overview and getting started
- [QUICKSTART.md](QUICKSTART.md) - 5-minute quick start
- [INTEGRATION.md](INTEGRATION.md) - Integration guide
- [examples/](examples/) - Complete examples

