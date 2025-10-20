# Hyperliquid Integration

Tentacle now supports [Hyperliquid](https://hyperliquid.xyz) - a high-performance decentralized exchange!

## Features

✅ **L2 Orderbook streaming** via WebSocket  
✅ **Real-time updates** with low latency  
✅ **Automatic reconnection**  
✅ **Channel-based architecture**  
✅ **Simple coin names** (BTC, ETH, etc.)

## Quick Start

```rust
use tentacle::{ExchangeType, OrderbookEvent, OrderbookStreamManager, StreamConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = StreamConfig::new()
        .with_exchanges(vec![ExchangeType::Hyperliquid])
        .with_symbols(vec!["BTC".to_string(), "ETH".to_string()]);

    let (mut manager, mut receiver) = 
        OrderbookStreamManager::create_with_channel(config)?;

    tokio::spawn(async move { manager.start().await });

    while let Some(event) = receiver.recv().await {
        if let OrderbookEvent::Snapshot(ob) = event {
            println!("{}: {:?}", ob.symbol, ob.get_best_bid());
        }
    }

    Ok(())
}
```

## Hyperliquid-Specific Details

### WebSocket Endpoint
- **URL**: `wss://api.hyperliquid.xyz/ws`

### Symbol Format
- **Hyperliquid uses simple coin names**: `BTC`, `ETH`, `SOL`, etc.
- No need for pairs like "BTCUSDT" - just the base asset name

### Subscription Type
- **L2 Orderbook**: `l2Book` subscription type
- Provides full orderbook depth
- Updates are sent as complete snapshots

### Message Format

**Subscribe:**
```json
{
  "method": "subscribe",
  "subscription": {
    "type": "l2Book",
    "coin": "BTC"
  }
}
```

**Response:**
```json
{
  "channel": "l2Book",
  "data": {
    "coin": "BTC",
    "time": 1234567890,
    "levels": [
      [{"px": "43250.0", "sz": "0.5", "n": 1}, ...],  // bids
      [{"px": "43251.0", "sz": "0.3", "n": 1}, ...]   // asks
    ]
  }
}
```

## Comparison with Other Exchanges

| Exchange | Symbol Format | WebSocket Protocol |
|----------|---------------|-------------------|
| Bybit | BTCUSDT | Custom |
| OKX | BTC-USDT-SWAP | Custom |
| Bitget | BTCUSDT | Custom |
| **Hyperliquid** | **BTC** | **Simple JSON** |

## Example: Multi-Exchange Monitoring

```rust
let config = StreamConfig::new()
    .with_exchanges(vec![
        ExchangeType::Bybit,
        ExchangeType::OKX,
        ExchangeType::Hyperliquid,  // ← Add Hyperliquid
    ])
    .with_symbols(vec!["BTC".to_string()]);

// Tentacle automatically formats symbols:
// Bybit:       "BTC" → "BTCUSDT"
// OKX:         "BTC" → "BTC-USDT-SWAP"
// Hyperliquid: "BTC" → "BTC" (no change!)
```

## Advanced: Direct Integration

```rust
use tentacle::{
    ChannelAdapter, ExchangeType,
    public_client::{
        hyperliquid::exchange::HyperliquidExchange,
        traits::Exchange,
    },
};

let (sender, receiver) = tokio::sync::mpsc::channel(1000);
let adapter = ChannelAdapter::new(ExchangeType::Hyperliquid, sender, true);

let mut exchange = HyperliquidExchange::new()
    .init_public_clients(1, Some(adapter));

tokio::spawn(async move {
    exchange.initialization().await.unwrap();
    exchange.subscribe_market_data(&["BTC".to_string()]).await.unwrap();
});

while let Some(event) = receiver.recv().await {
    // Process Hyperliquid events
}
```

## Run the Example

```bash
cargo run --example hyperliquid_example
```

## API Reference

Based on [Hyperliquid's WebSocket API documentation](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions):

### Supported Subscriptions
- ✅ **l2Book** - L2 orderbook (implemented)
- 🔄 **trades** - Trade feed (coming soon)
- 🔄 **candle** - Candlestick data (coming soon)
- 🔄 **allMids** - All mid prices (coming soon)
- 🔄 **bbo** - Best bid/offer only (coming soon)

### Features
- Full orderbook snapshots
- Real-time updates
- Low latency (~10-30ms typical)
- Clean JSON format
- No authentication required for public data

## Notes

- Hyperliquid is a **decentralized perpetual exchange**
- All markets are perpetuals (no spot markets)
- Funding rates available via REST API (not WebSocket)
- Very clean and simple WebSocket API design

## Resources

- [Hyperliquid Docs](https://hyperliquid.gitbook.io/hyperliquid-docs)
- [WebSocket API](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)
- [Info Endpoint](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)

---

Hyperliquid support is now fully integrated into Tentacle! 🚀

