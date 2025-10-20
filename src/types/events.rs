use crate::types::exchange::ExchangeType;
use crate::types::orderbook::{LocalOrderbook, OrderbookUpdate};
use serde::{Deserialize, Serialize};

/// Events that can be sent through the channel to external consumers
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum OrderbookEvent {
    /// Raw orderbook update from exchange
    Update(OrderbookUpdate),
    
    /// Processed orderbook snapshot (best bid/ask)
    Snapshot(LocalOrderbook),
    
    /// Connection status change
    ConnectionStatus {
        exchange: ExchangeType,
        connected: bool,
        message: String,
    },
    
    /// Subscription confirmation
    SubscriptionConfirmed {
        exchange: ExchangeType,
        symbols: Vec<String>,
    },
    
    /// Error occurred
    Error {
        exchange: ExchangeType,
        symbol: Option<String>,
        error: String,
    },
    
    /// Heartbeat/keepalive
    Heartbeat {
        exchange: ExchangeType,
        timestamp: u64,
    },
}

impl OrderbookEvent {
    pub fn exchange_type(&self) -> Option<ExchangeType> {
        match self {
            OrderbookEvent::Update(update) => Some(update.exchange_type),
            OrderbookEvent::Snapshot(orderbook) => Some(orderbook.exchange_type),
            OrderbookEvent::ConnectionStatus { exchange, .. } => Some(*exchange),
            OrderbookEvent::SubscriptionConfirmed { exchange, .. } => Some(*exchange),
            OrderbookEvent::Error { exchange, .. } => Some(*exchange),
            OrderbookEvent::Heartbeat { exchange, .. } => Some(*exchange),
        }
    }
    
    pub fn symbol(&self) -> Option<&str> {
        match self {
            OrderbookEvent::Update(update) => Some(&update.inst_id),
            OrderbookEvent::Snapshot(orderbook) => Some(&orderbook.symbol),
            OrderbookEvent::Error { symbol, .. } => symbol.as_deref(),
            _ => None,
        }
    }
}

