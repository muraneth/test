/// Adapter module to bridge existing exchange implementations with channel-based streaming
///
/// This module provides helper functions and traits to integrate existing WebSocket clients
/// with the new streaming architecture.
use crate::error::Error;
use crate::types::events::OrderbookEvent;
use crate::types::exchange::ExchangeType;
use crate::types::orderbook::{LocalOrderbook, OrderbookUpdate};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

/// A wrapper that adds channel capabilities to existing exchange clients
pub struct ChannelAdapter {
    /// Channel sender for events
    sender: mpsc::Sender<OrderbookEvent>,

    /// Exchange type
    exchange: ExchangeType,
}

impl ChannelAdapter {
    /// Create a new adapter
    pub fn new(exchange: ExchangeType, sender: mpsc::Sender<OrderbookEvent>) -> Self {
        Self { sender, exchange }
    }

    /// Send a connection status event
    pub async fn send_connection_status(&self, connected: bool, message: String) {
        let event = OrderbookEvent::ConnectionStatus {
            exchange: self.exchange,
            connected,
            message,
        };
        let _ = self.sender.send(event).await;
    }

    /// Send a subscription confirmation event
    pub async fn send_subscription_confirmed(&self, symbols: Vec<String>) {
        let event = OrderbookEvent::SubscriptionConfirmed {
            exchange: self.exchange,
            symbols,
        };
        let _ = self.sender.send(event).await;
    }

    /// Send an error event
    pub async fn send_error(&self, symbol: Option<String>, error: String) {
        let event = OrderbookEvent::Error {
            exchange: self.exchange,
            symbol,
            error,
        };
        let _ = self.sender.send(event).await;
    }

    /// Send a heartbeat event
    pub async fn send_heartbeat(&self, timestamp: u64) {
        let event = OrderbookEvent::Heartbeat {
            exchange: self.exchange,
            timestamp,
        };
        // Use try_send for heartbeats (don't block)
        let _ = self.sender.try_send(event);
    }

    pub async fn process_update(&self, update: OrderbookUpdate) -> Result<(), Error> {
        // Send the raw update event
        let event = OrderbookEvent::Update(update.clone());
        self.sender
            .send(event)
            .await
            .map_err(|e| Error::ChannelClosed(e.to_string()))?;

        Ok(())
    }
}

impl Clone for ChannelAdapter {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            exchange: self.exchange,
        }
    }
}

/// Helper trait to add channel support to existing exchange clients
/// Implement this on your WebSocket client structs
pub trait ChannelSupport {
    /// Set the channel adapter
    fn set_adapter(&mut self, adapter: ChannelAdapter);

    /// Get the channel adapter
    fn adapter(&self) -> Option<&ChannelAdapter>;

    /// Get mutable reference to the channel adapter
    fn adapter_mut(&mut self) -> Option<&mut ChannelAdapter>;
}
