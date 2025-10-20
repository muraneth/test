# Tentacle Architecture

## System Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                      External Project                           │
│                                                                 │
│  ┌──────────────┐         ┌──────────────┐                    │
│  │ Your Business│◄────────┤   Receiver   │                    │
│  │    Logic     │  Events │   (mpsc)     │                    │
│  └──────────────┘         └──────┬───────┘                    │
│                                   │                            │
└───────────────────────────────────┼────────────────────────────┘
                                    │
                         Tokio Channel (mpsc)
                                    │
┌───────────────────────────────────┼────────────────────────────┐
│                    Tentacle Library│                           │
│                                   │                            │
│  ┌────────────────────────────────▼──────────────────────────┐ │
│  │         OrderbookStreamManager                           │ │
│  │                                                          │ │
│  │  • Manages lifecycle                                    │ │
│  │  • Coordinates exchanges                                │ │
│  │  • Maintains local orderbooks (optional)                │ │
│  │  • Sends events through channel                         │ │
│  └───────────┬──────────────────────────┬──────────────────┘ │
│              │                          │                     │
│    ┌─────────▼────────┐      ┌─────────▼────────┐           │
│    │ ChannelAdapter   │      │ ChannelAdapter   │           │
│    │   (Bybit)        │      │    (OKX)         │           │
│    └─────────┬────────┘      └─────────┬────────┘           │
│              │                          │                     │
│    ┌─────────▼────────┐      ┌─────────▼────────┐           │
│    │ WebSocket Client │      │ WebSocket Client │           │
│    │    (Bybit)       │      │     (OKX)        │           │
│    └─────────┬────────┘      └─────────┬────────┘           │
└──────────────┼──────────────────────────┼────────────────────┘
               │                          │
         WebSocket                  WebSocket
               │                          │
┌──────────────▼──────────────────────────▼────────────────────┐
│                    Exchange APIs                             │
│                                                              │
│      Bybit WS          OKX WS          Bitget WS            │
└──────────────────────────────────────────────────────────────┘
```

## Data Flow

### 1. Initialization Flow

```
User Code
    │
    ├─1─► Creates StreamConfig
    │     (exchanges, symbols, settings)
    │
    ├─2─► Creates Channel
    │     (sender, receiver)
    │
    ├─3─► Creates OrderbookStreamManager
    │     (config, sender)
    │
    └─4─► Calls manager.start()
          │
          ├─► Creates ChannelAdapter for each exchange
          │
          ├─► Creates WebSocket clients
          │
          ├─► Connects to exchanges
          │   └─► Sends ConnectionStatus event
          │
          └─► Subscribes to symbols
              └─► Sends SubscriptionConfirmed event
```

### 2. Orderbook Update Flow

```
Exchange WebSocket
    │
    └─► WebSocket message arrives
        │
        ├─► Parse JSON
        │
        ├─► Convert to OrderbookUpdate
        │
        └─► ChannelAdapter.process_update()
            │
            ├─► Send Update event (raw data)
            │   └─► receiver.recv() ◄─── User receives
            │
            └─► If maintain_local == true:
                │
                ├─► Update LocalOrderbook
                │
                └─► Send Snapshot event (processed)
                    └─► receiver.recv() ◄─── User receives
```

### 3. Error Flow

```
Any Error Occurs
    │
    └─► ChannelAdapter.send_error()
        │
        └─► Send Error event
            │
            └─► receiver.recv()
                │
                └─► User handles error
                    (retry, alert, log, etc.)
```

## Component Responsibilities

### External Project (User Code)

**Responsibilities:**
- Create configuration
- Provide channel (or use provided channel)
- Consume events from receiver
- Implement business logic

**Does NOT handle:**
- WebSocket connections
- Message parsing
- Reconnection logic
- Orderbook maintenance

### OrderbookStreamManager

**Responsibilities:**
- Coordinate multiple exchanges
- Manage component lifecycle (start/stop)
- Maintain local orderbook cache (if enabled)
- Provide query interface (get_orderbook_snapshot)

**Does NOT handle:**
- Direct WebSocket communication
- Message format parsing
- Exchange-specific logic

### ChannelAdapter

**Responsibilities:**
- Bridge WebSocket clients to channel system
- Convert exchange data to OrderbookEvent
- Update local orderbooks
- Send events through channel

**Does NOT handle:**
- WebSocket connection management
- Raw message parsing
- Subscription logic

### WebSocket Client (Bybit/OKX/Bitget)

**Responsibilities:**
- Establish and maintain WebSocket connection
- Handle reconnection
- Parse exchange-specific message formats
- Convert to standard OrderbookUpdate format
- Use ChannelAdapter to send events

**Does NOT handle:**
- Business logic
- Event distribution
- Multi-exchange coordination

## Event Types and Their Sources

| Event Type | Source | When Sent |
|------------|--------|-----------|
| `ConnectionStatus` | WebSocket Client | On connect/disconnect |
| `SubscriptionConfirmed` | WebSocket Client | After successful subscription |
| `Update` | WebSocket Client | On every orderbook message (if raw mode) |
| `Snapshot` | ChannelAdapter | On every update (if maintain_local) |
| `Error` | Any Component | On any error |
| `Heartbeat` | WebSocket Client | Periodically |

## Configuration Flow

```
StreamConfig::new()
    │
    ├─► with_exchanges(vec![...])
    │   └─► Determines which exchanges to connect to
    │
    ├─► with_symbols(vec![...])
    │   └─► Determines which symbols to subscribe to
    │
    ├─► with_connections_per_exchange(n)
    │   └─► Load balancing across n WebSocket connections
    │
    ├─► with_channel_buffer_size(size)
    │   └─► Sets mpsc channel buffer capacity
    │
    ├─► with_auto_reconnect(bool)
    │   └─► Enables/disables automatic reconnection
    │
    └─► with_raw_updates(bool)
        └─► If true: Send Update events
            If false: Send Snapshot events (default)
```

## Thread/Task Model

```
┌─────────────────────────────────────────────┐
│  Main Task (User Code)                      │
│  • Creates manager and receiver             │
│  • Spawns manager task                      │
│  • Receives and processes events            │
└─────────────────────────────────────────────┘

┌─────────────────────────────────────────────┐
│  Manager Task                               │
│  • Coordinates exchange clients             │
│  • Manages lifecycle                        │
└─────────────────────────────────────────────┘
         │
         ├─► WebSocket Task (Bybit #1)
         │   • Read loop
         │   • Write loop
         │   • Heartbeat loop
         │
         ├─► WebSocket Task (Bybit #2)
         │
         ├─► WebSocket Task (OKX #1)
         │
         └─► ... more exchange tasks
```

## Memory Management

### Channel Buffer

```
┌─────────────────────────────────────┐
│  Channel Buffer (configurable)      │
│                                     │
│  [Event][Event][Event]...[Event]    │
│   ^                         ^       │
│   │                         │       │
│  Sender               Receiver      │
│                                     │
│  If full: try_send() drops event    │
│  If full: send() waits              │
└─────────────────────────────────────┘
```

### Local Orderbook Cache

```
┌─────────────────────────────────────┐
│  HashMap<String, LocalOrderbook>    │
│                                     │
│  "Bybit:BTCUSDT" -> LocalOrderbook  │
│  "OKX:BTCUSDT"   -> LocalOrderbook  │
│  "Bybit:ETHUSDT" -> LocalOrderbook  │
│  ...                                │
│                                     │
│  Wrapped in Arc<Mutex<>>            │
│  for thread-safe access             │
└─────────────────────────────────────┘
```

## Extension Points

### 1. Add New Exchange

```rust
// 1. Add to ExchangeType enum
pub enum ExchangeType {
    Bybit,
    Okx,
    Bitget,
    NewExchange, // Add here
}

// 2. Implement WebSocket client
pub struct NewExchangeClient {
    adapter: Option<ChannelAdapter>,
    // ... other fields
}

// 3. Use ChannelAdapter in message handler
impl NewExchangeClient {
    async fn handle_message(&self, msg: Message) {
        let update = parse_message(msg);
        if let Some(adapter) = &self.adapter {
            adapter.process_update(update).await;
        }
    }
}

// 4. Integrate with OrderbookStreamManager
```

### 2. Custom Event Processing

```rust
// User can implement any processing logic
while let Some(event) = receiver.recv().await {
    // Custom filtering
    if should_process(&event) {
        // Custom transformation
        let processed = transform(event);
        
        // Custom action
        handle_processed(processed).await;
    }
}
```

### 3. Multiple Processing Pipelines

```rust
// Pipeline 1: Real-time trading
tokio::spawn(async move {
    while let Some(event) = receiver1.recv().await {
        trade_executor.execute(event).await;
    }
});

// Pipeline 2: Analytics
tokio::spawn(async move {
    while let Some(event) = receiver2.recv().await {
        analytics.record(event).await;
    }
});

// Pipeline 3: Logging
tokio::spawn(async move {
    while let Some(event) = receiver3.recv().await {
        logger.log(event).await;
    }
});
```

## Performance Characteristics

### Throughput

- **Channel capacity**: Configurable (default: 10,000 events)
- **Send operation**: 
  - `try_send()`: O(1), non-blocking
  - `send().await`: O(1), may block if full
- **Receive operation**: O(1), blocks until event available

### Latency

```
Exchange → WebSocket → Parse → ChannelAdapter → Channel → User
   ~10ms      ~1ms      ~0.1ms      ~0.1ms        ~0.01ms   ~?ms

Total library overhead: ~1-2ms
User processing time: Depends on business logic
```

### Memory

- **Per orderbook**: ~200 bytes (1 bid + 1 ask level)
- **Per event**: ~500-2000 bytes (depends on depth)
- **Channel buffer**: buffer_size × event_size

Example: 10,000 buffer × 1KB event = ~10MB

### CPU

- Minimal CPU usage when idle
- WebSocket parsing: ~1% CPU per connection
- Event sending: ~0.1% CPU
- Main overhead from network I/O

## Concurrency Model

```
┌─────────────────────────────────────────────┐
│  Tokio Runtime                              │
│                                             │
│  [Task] [Task] [Task] ... [Task]            │
│    ↕      ↕      ↕          ↕               │
│  ┌─────────────────────────────┐            │
│  │  Work-stealing scheduler    │            │
│  └─────────────────────────────┘            │
│                ↕                             │
│  ┌─────────────────────────────┐            │
│  │      Thread Pool            │            │
│  │  [Thread][Thread][Thread]   │            │
│  └─────────────────────────────┘            │
└─────────────────────────────────────────────┘
```

All async operations use Tokio's runtime. No blocking operations in hot paths.

## Error Recovery

```
Error Occurs
    │
    ├─► Send Error event to user
    │
    └─► If auto_reconnect == true:
        │
        ├─► Wait exponential backoff
        │
        ├─► Attempt reconnection
        │   │
        │   ├─► Success: Resume operation
        │   │           Send ConnectionStatus (connected)
        │   │
        │   └─► Failure: Retry (max attempts)
        │               If max reached: Stop
        │
        └─► If auto_reconnect == false:
            └─► Stop connection
                User must handle restart
```

## Design Principles

1. **Separation of Concerns**: Network layer separate from business logic
2. **Type Safety**: Strong typing throughout, compile-time guarantees
3. **Async-First**: Built on Tokio for maximum concurrency
4. **Loosely Coupled**: Communication only via channels
5. **Extensible**: Easy to add new exchanges or processing logic
6. **Resilient**: Automatic reconnection, comprehensive error handling
7. **Observable**: Rich event types for monitoring and debugging

---

This architecture enables:
- ✅ High performance (low latency, high throughput)
- ✅ Reliability (auto-reconnect, error recovery)
- ✅ Flexibility (custom processing, multiple consumers)
- ✅ Maintainability (clear responsibilities, type safety)
- ✅ Scalability (multiple exchanges, multiple symbols)

