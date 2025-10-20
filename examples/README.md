# Tentacle Examples

This directory contains example applications demonstrating how to use the Tentacle library for streaming orderbook data.

## Examples

### 1. Basic Usage (`basic_usage.rs`)

The simplest way to get started with Tentacle. Shows how to:
- Create a configuration
- Initialize the stream manager
- Receive and process orderbook events

**Run:**
```bash
cargo run --example basic_usage
```

**Key concepts:**
- Using `create_with_channel()` for convenience
- Processing different event types
- Basic error handling

---

### 2. Custom Channel (`custom_channel.rs`)

Demonstrates how to use your own Tokio channel with Tentacle. Useful when you need:
- Custom channel buffer sizes
- Integration with existing channel infrastructure
- More control over channel behavior

**Run:**
```bash
cargo run --example custom_channel
```

**Key concepts:**
- Creating a custom `mpsc::channel`
- Passing the sender to `OrderbookStreamManager::new()`
- Managing the receiver independently

---

### 3. Multiple Consumers (`multi_consumer.rs`)

Shows how to fan out orderbook data to multiple consumers using a broadcast channel. Perfect for:
- Different processing pipelines
- Filtering different subsets of data
- Parallel processing

**Run:**
```bash
cargo run --example multi_consumer
```

**Key concepts:**
- Using `broadcast::channel` for multiple consumers
- Bridging mpsc → broadcast
- Different consumers processing different data

---

## Running Examples

All examples can be run with:

```bash
# Run a specific example
cargo run --example <example_name>

# Run with release optimizations (faster)
cargo run --release --example <example_name>

# Run with debug output
RUST_LOG=debug cargo run --example <example_name>
```

## Example Output

When you run an example, you should see output similar to:

```
=== Tentacle Orderbook Streaming Example ===

Configuration:
  Exchanges: [Bybit, Okx, Bitget]
  Symbols: ["BTCUSDT", "ETHUSDT"]
  Connections per exchange: 2
  Channel buffer size: 10000

Manager created successfully!

[1] Connection: Bybit - Connecting...
[2] Connection: Okx - Connecting...
[3] Subscription confirmed on Bybit
  Symbols: ["BTCUSDT", "ETHUSDT"]
[4] Orderbook Snapshot: Bybit - BTCUSDT
  Best Bid: 0.5 @ 43250.00
  Best Ask: 0.3 @ 43251.50
  Valid: true, Initialized: true
```

## Integrating into Your Project

To use Tentacle in your own project, add it as a dependency:

```toml
[dependencies]
tentacle = { path = "../path/to/tentacle" }
tokio = { version = "1.28", features = ["full"] }
```

Then use the patterns from these examples in your code!

## Need Help?

- Check the main [README.md](../README.md) for API documentation
- Look at the source code of the examples for detailed comments
- Open an issue on GitHub if you have questions

