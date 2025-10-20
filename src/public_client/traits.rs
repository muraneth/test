use async_trait::async_trait;

use crate::error::Error;
use crate::handler::{ChannelAdapter, UnifiedAdapter};
use crate::types::token::TokenPair;

#[async_trait]
pub trait PublicDataClient: Send + Sync {
    fn connection_id(&self) -> usize;

    async fn initialize(&mut self) -> Result<(), Error>;
    async fn subscribe(&mut self, symbols: &[String]) -> Result<(), Error>;
    
    // Set adapter for streaming (channel or hook)
    fn set_adapter(&mut self, adapter: UnifiedAdapter);
}

#[async_trait]
pub trait PublicRestClient: Send + Sync {
    async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error>;
    async fn get_all_futures_pairs(&self) -> Result<Vec<TokenPair>, Error>;
}

#[async_trait]
pub trait Exchange {
    fn init_public_clients(self, connection_count: usize, adapter: Option<UnifiedAdapter>) -> Self;
    async fn initialization(&mut self) -> Result<(), Error>;
    async fn subscribe_market_data(&mut self, symbols: &[String]) -> Result<(), Error>;
}
