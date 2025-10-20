// Core modules
pub mod error;
pub mod types;
pub mod public_client;
pub mod utils;
pub mod handler;
pub mod exchange_base;

// Re-export commonly used types and main API
pub use error::Error;
// pub use handler::{OrderbookStreamManager, StreamConfig, UnifiedAdapter};
pub use handler::{ StreamConfig, UnifiedAdapter};

pub use handler::channel_adapter::{ChannelAdapter, ChannelSupport};
pub use handler::hook_adapter::{HookAdapter, OrderbookHookHandler, SimpleHookHandler, OrderbookMaintainingHookHandler};
pub use types::events::OrderbookEvent;
pub use types::orderbook::{LocalOrderbook, OrderbookLevel, OrderbookUpdate, UpdateType};
pub use types::exchange::ExchangeType;
pub use types::token::TokenPair;
pub use types::display::OrderbookDisplay;

