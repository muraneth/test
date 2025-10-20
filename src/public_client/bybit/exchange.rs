use crate::handler::{ChannelAdapter, UnifiedAdapter};
use crate::error::Error;
use crate::log_info;
use crate::public_client::bybit::rest_client::BybitRestClient;
use crate::public_client::bybit::ws_client::BybitPublicClient;
use crate::public_client::common::BaseExchange;
use crate::public_client::traits::*;
use crate::types::*;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
pub struct BybitExchange {
    base: BaseExchange<BybitPublicClient, BybitRestClient>,
}

impl BybitExchange {
    pub fn new() -> Self {
        let rest_client = BybitRestClient::new();
        Self {
            base: BaseExchange {
                exchange_type: ExchangeType::Bybit,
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
            .filter(|pair| pair.inst_id.ends_with("USDT"))
            .map(|pair| pair.clone())
            .collect();
        Ok(usdt_pairs)
    }
}

#[async_trait]
impl Exchange for BybitExchange {
    fn init_public_clients(
        mut self,
        connection_count: usize,
        adapter: Option<UnifiedAdapter>,
    ) -> Self {
        let mut public_clients: Vec<BybitPublicClient> = vec![];
        self.base.connection_count = connection_count;
        for connection_id in 0..self.base.connection_count {
            let mut public_client = BybitPublicClient::new(connection_id);
            if let Some(ref adapter) = adapter {
                public_client.set_adapter(adapter.clone());
            }
            public_clients.push(public_client);
        }
        self.base.public_clients = Some(Arc::new(Mutex::new(public_clients)));
        self
    }

    async fn initialization(&mut self) -> Result<(), Error> {
        log_info!("initializing Bybit connections...");
        self.base.initialization().await?;
        log_info!("Bybit connections initialized");
        Ok(())
    }

    async fn subscribe_market_data(&mut self, symbols: &[String]) -> Result<(), Error> {
        log_info!("bybit subscribing to bybit symbols: {:?}", symbols);
        let formatted_symbols: Vec<String> = symbols.iter().map(|s| format_bybit_symbol(s)).collect();
        self.base.subscribe_market_data(&formatted_symbols).await
    }



   
}
fn format_bybit_symbol(symbol: &str) -> String {
   
    format!("{}USDT",symbol)
}