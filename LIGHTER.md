# Lighter (zkLighter) Integration

Tentacle now supports **Lighter** - a Layer 2 decentralized perpetual exchange on zkSync!

## Features

✅ **L2 Orderbook streaming** via WebSocket  
✅ **Real-time updates** with low latency  
✅ **Automatic reconnection**  
✅ **Channel-based architecture**  
✅ **Market index-based** subscriptions

## Quick Start

```rust
use tentacle::{ExchangeType, OrderbookEvent, ChannelAdapter};
use tentacle::public_client::{lighter::exchange::LighterExchange, traits::Exchange};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (sender, mut receiver) = mpsc::channel(1000);
    
    let adapter = ChannelAdapter::new(ExchangeType::Lighter, sender, true);
    let mut lighter = LighterExchange::new()
        .init_public_clients(1, Some(adapter));

    tokio::spawn(async move {
        lighter.initialization().await.unwrap();
        // Subscribe to market 0 (typically BTC-USD)
        lighter.subscribe_market_data(&["0".to_string()]).await.unwrap();
    });

    while let Some(event) = receiver.recv().await {
        if let OrderbookEvent::Snapshot(ob) = event {
            println!("Market {}: {:?}", ob.symbol, ob.get_best_bid());
        }
    }

    Ok(())
}
```

## Lighter-Specific Details

### WebSocket Endpoint
- **URL**: `wss://mainnet.zklighter.elliot.ai/stream`
- **Network**: zkSync Era Layer 2

### Market Index System
Unlike other exchanges that use symbol strings (BTCUSDT), Lighter uses **market indices**:
- Market `0` = BTC-USD
- Market `1` = ETH-USD
- Market `2` = Other pairs...

You need to know the market index for each pair you want to subscribe to.

### Subscription Format

**Subscribe:**
```json
{
  "type": "subscribe",
  "channel": "order_book/0"
}
```

**Response:**
```json
{
  "channel": "order_book:0",
  "type": "update/order_book",
  "offset": 12345,
  "order_book": {
    "code": 0,
    "bids": [
      {"price": "43250.50", "size": "0.5"},
      {"price": "43249.00", "size": "1.2"}
    ],
    "asks": [
      {"price": "43251.00", "size": "0.3"},
      {"price": "43252.50", "size": "0.8"}
    ],
    "offset": 12345
  }
}
```

## Usage Example

### Subscribe to Specific Markets

```rust
use tentacle::{ExchangeType, ChannelAdapter};
use tentacle::public_client::{lighter::exchange::LighterExchange, traits::Exchange};

let (sender, receiver) = tokio::sync::mpsc::channel(1000);
let adapter = ChannelAdapter::new(ExchangeType::Lighter, sender, true);
let mut exchange = LighterExchange::new().init_public_clients(1, Some(adapter));

tokio::spawn(async move {
    exchange.initialization().await.unwrap();
    
    // Subscribe to markets by index
    exchange.subscribe_market_data(&[
        "0".to_string(),  // BTC-USD
        "1".to_string(),  // ETH-USD
    ]).await.unwrap();
});

// Receive orderbook events
while let Some(event) = receiver.recv().await {
    // Process events
}
```

### Using High-Level API

```rust
use tentacle::{ExchangeType, OrderbookStreamManager, StreamConfig};

let config = StreamConfig::new()
    .with_exchanges(vec![ExchangeType::Lighter])
    .with_symbols(vec![
        "0".to_string(),  // Market indices
        "1".to_string(),
    ]);

let (mut manager, mut receiver) = 
    OrderbookStreamManager::create_with_channel(config)?;

tokio::spawn(async move { manager.start().await });

while let Some(event) = receiver.recv().await {
    // Process Lighter events
}
```

## Comparison with Other Exchanges

| Exchange | Symbol Format | Market ID |
|----------|---------------|-----------|
| Bybit | BTCUSDT | String |
| OKX | BTC-USDT-SWAP | String |
| Hyperliquid | BTC | String |
| **Lighter** | **0, 1, 2...** | **Integer** |

## Important Notes

### Market Index Mapping
Lighter uses numeric market indices instead of symbol strings. You need to:

1. **Know the market indices** beforehand, or
2. **Fetch from API** (when implemented), or
3. **Use a hardcoded mapping**:

```rust
let market_map = [
    ("BTC", "0"),
    ("ETH", "1"),
    // Add more as needed
].iter().cloned().collect::<HashMap<&str, &str>>();
```

### No Symbol in Subscription
The subscription doesn't include a symbol name - only the market index. The response includes the market index in the channel name.

### Full Snapshots
Lighter sends complete orderbook snapshots on every update (not deltas).

## Run the Example

```bash
cargo run --example lighter_example
```

## Multi-Exchange with Lighter

```rust
let config = StreamConfig::new()
    .with_exchanges(vec![
        ExchangeType::Bybit,
        ExchangeType::Hyperliquid,
        ExchangeType::Lighter,  // ← Add Lighter
    ])
    .with_symbols(vec!["BTC".to_string()]);

// Tentacle formats symbols appropriately:
// Bybit:       "BTC" → "BTCUSDT"
// Hyperliquid: "BTC" → "BTC"
// Lighter:     "BTC" → "BTC" (you'll need to map to market index manually)
```

## Features

- ✅ Full L2 orderbook
- ✅ Real-time updates
- ✅ Auto-reconnection
- ✅ Low latency
- ✅ Channel-based streaming

## Resources

- [Lighter Documentation](https://docs.lighter.xyz/)
- [WebSocket API](https://mainnet.zklighter.elliot.ai/stream)
- [zkSync Era](https://zksync.io/)

---

Lighter DEX support is now integrated into Tentacle! 🚀

