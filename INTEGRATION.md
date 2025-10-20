# Integration Guide

This guide explains how to integrate Tentacle into your existing exchange implementation to enable channel-based streaming.

## Overview

Tentacle provides a framework for streaming orderbook data through channels. To integrate it with your exchange WebSocket clients, you need to:

1. Pass a channel sender to your exchange clients
2. Send `OrderbookEvent`s through the channel when data arrives
3. Handle connection lifecycle events

## Integration Pattern

### 1. Modify Exchange Trait to Accept Channel Sender

```rust
use tokio::sync::mpsc;
use crate::types::events::OrderbookEvent;

#[async_trait]
pub trait PublicDataClient: Send + Sync {
    fn connection_id(&self) -> usize;
    
    async fn initialize(&mut self) -> Result<(), Error>;
    
    async fn subscribe(&mut self, symbols: &[String]) -> Result<(), Error>;
    
    // Add this method to inject the channel sender
    fn set_event_sender(&mut self, sender: mpsc::Sender<OrderbookEvent>);
}
```

### 2. Update WebSocket Client Implementation

Here's an example for Bybit (similar pattern for OKX, Bitget, etc.):

```rust
pub struct BybitPublicClient {
    // ... existing fields ...
    event_sender: Option<mpsc::Sender<OrderbookEvent>>,
}

impl BybitPublicClient {
    pub fn new(connection_id: usize) -> Self {
        Self {
            // ... existing initialization ...
            event_sender: None,
        }
    }
    
    pub fn set_event_sender(&mut self, sender: mpsc::Sender<OrderbookEvent>) {
        self.event_sender = Some(sender);
    }
}
```

### 3. Send Events When Processing WebSocket Messages

In your WebSocket message handler:

```rust
async fn handle_websocket_message(&self, msg: Message) -> Result<(), Error> {
    // ... parse the message ...
    
    // Create OrderbookUpdate from the exchange message
    let update = OrderbookUpdate::new(
        ExchangeType::Bybit,
        symbol,
        inst_id,
        UpdateType::Delta,
        bids,
        asks,
        timestamp,
        local_timestamp,
    );
    
    // Send the event through the channel if sender is available
    if let Some(sender) = &self.event_sender {
        let event = OrderbookEvent::Update(update);
        
        // Non-blocking send (drops if channel is full)
        let _ = sender.try_send(event);
        
        // Or blocking send (waits if channel is full)
        // let _ = sender.send(event).await;
    }
    
    // If maintaining local orderbooks, also update them
    if self.config.maintain_local_orderbook {
        self.update_local_orderbook(&update).await?;
        
        // Optionally send snapshot event
        if let Some(orderbook) = self.get_orderbook(&symbol) {
            if let Some(sender) = &self.event_sender {
                let _ = sender.try_send(OrderbookEvent::Snapshot(orderbook));
            }
        }
    }
    
    Ok(())
}
```

### 4. Send Connection Status Events

```rust
async fn connect(&mut self) -> Result<(), Error> {
    // ... connection logic ...
    
    // On successful connection
    if let Some(sender) = &self.event_sender {
        let _ = sender.try_send(OrderbookEvent::ConnectionStatus {
            exchange: ExchangeType::Bybit,
            connected: true,
            message: "Connected successfully".to_string(),
        });
    }
    
    Ok(())
}

async fn handle_disconnect(&mut self) {
    // On disconnect
    if let Some(sender) = &self.event_sender {
        let _ = sender.try_send(OrderbookEvent::ConnectionStatus {
            exchange: ExchangeType::Bybit,
            connected: false,
            message: "Connection lost".to_string(),
        });
    }
}
```

### 5. Send Subscription Confirmation

```rust
async fn subscribe(&mut self, symbols: &[String]) -> Result<(), Error> {
    // ... subscription logic ...
    
    // After successful subscription
    if let Some(sender) = &self.event_sender {
        let _ = sender.try_send(OrderbookEvent::SubscriptionConfirmed {
            exchange: ExchangeType::Bybit,
            symbols: symbols.to_vec(),
        });
    }
    
    Ok(())
}
```

### 6. Send Error Events

```rust
async fn handle_error(&self, symbol: Option<String>, error: Error) {
    if let Some(sender) = &self.event_sender {
        let _ = sender.try_send(OrderbookEvent::Error {
            exchange: ExchangeType::Bybit,
            symbol,
            error: error.to_string(),
        });
    }
}
```

### 7. Integrate with OrderbookStreamManager

Update `streaming/manager.rs` to create and configure exchange clients:

```rust
impl OrderbookStreamManager {
    pub async fn start(&mut self) -> Result<(), Error> {
        // ... existing initialization ...
        
        // Create exchange clients for each configured exchange
        for exchange_type in &self.config.exchanges {
            match exchange_type {
                ExchangeType::Bybit => {
                    let mut client = BybitPublicClient::new(0);
                    client.set_event_sender(self.sender.clone());
                    client.initialize().await?;
                    client.subscribe(&self.config.symbols).await?;
                    
                    // Store client reference for later use
                    // self.clients.insert(...);
                }
                ExchangeType::Okx => {
                    // Similar for OKX
                }
                // ... other exchanges ...
            }
        }
        
        Ok(())
    }
}
```

## Complete Integration Example

Here's a complete minimal example:

```rust
// In your WebSocket client
use tokio::sync::mpsc;
use crate::types::events::OrderbookEvent;

pub struct ExchangeClient {
    event_sender: Option<mpsc::Sender<OrderbookEvent>>,
    // ... other fields ...
}

impl ExchangeClient {
    pub fn with_channel_sender(mut self, sender: mpsc::Sender<OrderbookEvent>) -> Self {
        self.event_sender = Some(sender);
        self
    }
    
    async fn process_message(&self, data: serde_json::Value) {
        // Parse the data into OrderbookUpdate
        let update = self.parse_orderbook_update(data);
        
        // Send through channel
        if let Some(sender) = &self.event_sender {
            if let Err(e) = sender.send(OrderbookEvent::Update(update)).await {
                eprintln!("Failed to send event: {}", e);
            }
        }
    }
}
```

## Best Practices

### 1. Non-blocking Sends

Use `try_send()` instead of `send().await` in hot paths to avoid blocking:

```rust
// Good for high-frequency updates
let _ = sender.try_send(event);

// Only use blocking send when you must guarantee delivery
sender.send(event).await?;
```

### 2. Error Handling

Always wrap channel sends in error handling:

```rust
if let Err(e) = sender.try_send(event) {
    // Log but don't panic - channel might be full or closed
    eprintln!("Failed to send event: {}", e);
}
```

### 3. Event Prioritization

Consider different strategies for different event types:

```rust
match event {
    // Critical events - use blocking send
    OrderbookEvent::Error { .. } => {
        let _ = sender.send(event).await;
    }
    
    // High-frequency events - use try_send
    OrderbookEvent::Update(_) => {
        let _ = sender.try_send(event);
    }
    
    // Medium priority
    OrderbookEvent::Snapshot(_) => {
        let _ = sender.try_send(event);
    }
}
```

### 4. Heartbeats

Send periodic heartbeats to detect stale connections:

```rust
tokio::spawn(async move {
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    loop {
        interval.tick().await;
        
        if let Some(sender) = &event_sender {
            let _ = sender.try_send(OrderbookEvent::Heartbeat {
                exchange: ExchangeType::Bybit,
                timestamp: Utc::now().timestamp_millis() as u64,
            });
        }
    }
});
```

## Testing Integration

Create a simple test to verify integration:

```rust
#[tokio::test]
async fn test_channel_integration() {
    let (sender, mut receiver) = mpsc::channel(100);
    
    let mut client = BybitPublicClient::new(0);
    client.set_event_sender(sender);
    
    // Initialize and subscribe
    client.initialize().await.unwrap();
    client.subscribe(&["BTCUSDT".to_string()]).await.unwrap();
    
    // Should receive connection and subscription events
    let event = receiver.recv().await.unwrap();
    assert!(matches!(event, OrderbookEvent::ConnectionStatus { .. }));
    
    let event = receiver.recv().await.unwrap();
    assert!(matches!(event, OrderbookEvent::SubscriptionConfirmed { .. }));
}
```

## Migration Checklist

- [ ] Add `event_sender` field to all exchange client structs
- [ ] Implement `set_event_sender()` method
- [ ] Send `ConnectionStatus` events on connect/disconnect
- [ ] Send `SubscriptionConfirmed` events after successful subscription
- [ ] Send `Update` or `Snapshot` events when orderbook data arrives
- [ ] Send `Error` events when errors occur
- [ ] Optional: Send `Heartbeat` events periodically
- [ ] Update `OrderbookStreamManager::start()` to create and configure clients
- [ ] Test with a simple example
- [ ] Update documentation

## Questions?

If you have questions about integration, please:
1. Check the examples in `examples/`
2. Review existing exchange implementations
3. Open an issue on GitHub

