// exchange/okx/exchange.rs
use crate::handler::UnifiedAdapter;
use crate::error::Error;
use crate::public_client::common::BaseExchange;
use crate::public_client::traits::*;

use crate::public_client::okx::rest_client::OkxRestClient;
use crate::public_client::okx::ws_client::OkxPublicClient;
use crate::types::*;
use crate::{log_error, log_info};
use async_trait::async_trait;

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct OkxExchange {
    base: BaseExchange<OkxPublicClient, OkxRestClient>,
}

impl OkxExchange {
    pub fn new() -> Self {
        let rest_client = OkxRestClient::new();
        Self {
            base: BaseExchange {
                exchange_type: ExchangeType::OKX,
                public_clients: None,
                connection_count: 0,
                rest_client: Some(Arc::new(Mutex::new(rest_client))),
                symbol_distribution: HashMap::new(),
            },
        }
    }

    pub async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error> {
        self.base.get_all_spot_symbols().await
    }

    pub async fn get_all_futures_pairs(&self) -> Result<Vec<TokenPair>, Error> {
        self.base.get_all_futures_pairs().await
    }
    pub async fn get_all_futures_pairs_with_usdt(&self) -> Result<Vec<TokenPair>, Error> {
        let pairs = self.base.get_all_futures_pairs().await?;
        let usdt_pairs: Vec<TokenPair> = pairs
            .iter()
            .filter(|pair| pair.inst_id.ends_with("USDT-SWAP"))
            .map(|pair| pair.clone())
            .collect();
        Ok(usdt_pairs)
    }
}

#[async_trait]
impl Exchange for OkxExchange {
    fn init_public_clients(
        mut self,
        connection_count: usize,
        adapter: Option<UnifiedAdapter>,
    ) -> Self {
        let mut public_clients: Vec<OkxPublicClient> = vec![];
        self.base.connection_count = connection_count;
        for connection_id in 0..self.base.connection_count {
            let public_client = OkxPublicClient::new(connection_id, adapter.clone());
           
            public_clients.push(public_client);
        }
        self.base.public_clients = Some(Arc::new(Mutex::new(public_clients)));
        self
    }

    async fn initialization(&mut self) -> Result<(), Error> {
        log_info!("initializing OKX connections...");
        self.base.initialization().await?;
        log_info!("OKX connections initialized");
        Ok(())
    }

    async fn subscribe_market_data(&mut self, symbols: &[String]) -> Result<(), Error> {

        let formatted_symbols: Vec<String> = symbols.iter().map(|s| format_okx_symbol(s)).collect();

        self.base.subscribe_market_data(&formatted_symbols).await
    }

   
}

// Helper function for OKX symbol formatting if needed
fn format_okx_symbol(symbol: &str) -> String {
    // OKX might require a different symbol format
    // This is just a placeholder - replace with actual formatting if needed
    // For example: BTC-USDT-SWAP for futures contracts
    // Check OKX API documentation for exact format requirements
    format!("{}-USDT-SWAP",symbol)
}
