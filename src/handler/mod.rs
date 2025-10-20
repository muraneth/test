pub mod config;
// pub mod manager;
pub mod channel_adapter;
pub mod hook_adapter;
pub mod symbol_formatter;

pub use config::StreamConfig;
// pub use manager::OrderbookStreamManager;
pub use channel_adapter::{ChannelAdapter, ChannelSupport};
pub use hook_adapter::{HookAdapter, OrderbookHookHandler, SimpleHookHandler, OrderbookMaintainingHookHandler};
pub use symbol_formatter::format_symbols_for_exchange;

/// Unified adapter enum that can be either channel or hook based
#[derive(Clone)]
pub enum UnifiedAdapter {
    Channel(ChannelAdapter),
    Hook(HookAdapter),
}

impl UnifiedAdapter {
    /// Create a channel-based adapter
    pub fn channel(
        exchange: crate::types::exchange::ExchangeType,
        sender: tokio::sync::mpsc::Sender<crate::types::events::OrderbookEvent>,
    ) -> Self {
        Self::Channel(ChannelAdapter::new(exchange, sender))
    }
    
    /// Create a hook-based adapter
    pub fn hook(
        exchange: crate::types::exchange::ExchangeType,
        handler: std::sync::Arc<dyn OrderbookHookHandler>,
    ) -> Self {
        Self::Hook(HookAdapter::new(exchange, handler))
    }
    
   
    
    /// Process orderbook update
    pub async fn process_update(&self, update: crate::types::orderbook::OrderbookUpdate) -> Result<(), crate::error::Error> {
        match self {
            Self::Channel(adapter) => adapter.process_update(update).await,
            Self::Hook(adapter) => adapter.process_update(update).await,
        }
    }
    
   
}

