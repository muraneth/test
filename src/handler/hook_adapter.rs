/// Hook-based adapter for direct function calls instead of channel streaming
///
/// This module provides a hook-based system where events are directly
/// called as functions instead of being sent through channels.
/// This is useful for:
/// - Lower latency (no channel overhead)
/// - Direct control flow
/// - Custom processing logic
/// - Integration with existing systems
use crate::error::Error;
use crate::types::events::OrderbookEvent;
use crate::types::exchange::ExchangeType;
use crate::types::orderbook::{LocalOrderbook, OrderbookUpdate};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Hook handler for orderbook events
pub trait OrderbookHookHandler: Send + Sync {
    /// Handle orderbook updates
    fn on_update(&self, update: OrderbookUpdate);
}

/// Hook adapter that calls functions directly instead of using channels
pub struct HookAdapter {
    /// Exchange type
    exchange: ExchangeType,

    /// Hook handler
    handler: Arc<dyn OrderbookHookHandler>,
}

impl HookAdapter {
    /// Create a new hook adapter
    pub fn new(exchange: ExchangeType, handler: Arc<dyn OrderbookHookHandler>) -> Self {
        Self { exchange, handler }
    }

    /// Process orderbook update via hook
    pub async fn process_update(&self, update: OrderbookUpdate) -> Result<(), Error> {
        self.handler.on_update(update);
        Ok(())
    }
}

impl Clone for HookAdapter {
    fn clone(&self) -> Self {
        Self {
            exchange: self.exchange,
            handler: self.handler.clone(),
        }
    }
}

/// Simple hook handler implementation for testing
pub struct SimpleHookHandler {
    pub exchange: ExchangeType,
}

impl SimpleHookHandler {
    pub fn new(exchange: ExchangeType) -> Self {
        Self { exchange }
    }
}

impl OrderbookHookHandler for SimpleHookHandler {
    fn on_update(&self, update: OrderbookUpdate) {
        println!(
            "[{}] Update: {} - {} levels",
            update.exchange_type,
            update.symbol,
            update.bids.len() + update.asks.len()
        );
    }
}

/// Hook handler that maintains local orderbooks
pub struct OrderbookMaintainingHookHandler {
    pub exchange: ExchangeType,
    pub orderbooks: Arc<Mutex<std::collections::HashMap<String, LocalOrderbook>>>,
}

impl OrderbookMaintainingHookHandler {
    pub fn new(exchange: ExchangeType) -> Self {
        Self {
            exchange,
            orderbooks: Arc::new(Mutex::new(std::collections::HashMap::new())),
        }
    }

    pub async fn get_orderbook(&self, symbol: &str) -> Option<LocalOrderbook> {
        let orderbooks = self.orderbooks.lock().await;
        orderbooks.get(symbol).cloned()
    }

    pub async fn get_all_orderbooks(&self) -> std::collections::HashMap<String, LocalOrderbook> {
        let orderbooks = self.orderbooks.lock().await;
        orderbooks.clone()
    }
}

impl OrderbookHookHandler for OrderbookMaintainingHookHandler {
    fn on_update(&self, update: OrderbookUpdate) {
        let orderbooks = self.orderbooks.clone();
        let symbol = update.symbol.clone();
        let update = update.clone();
        tokio::spawn(async move {
            let mut books = orderbooks.lock().await;
            if let Some(book) = books.get_mut(&symbol) {
                _ = book.apply_update(update);
            }
        });
    }
}
