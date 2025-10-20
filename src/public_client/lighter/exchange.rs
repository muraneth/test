use crate::handler::ChannelAdapter;
use crate::error::Error;
use crate::log_info;
use crate::public_client::lighter::rest_client::LighterRestClient;
use crate::public_client::lighter::ws_client::LighterPublicClient;
use crate::public_client::common::BaseExchange;
use crate::public_client::traits::*;
use crate::types::*;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

pub struct LighterExchange {
    base: BaseExchange<LighterPublicClient, LighterRestClient>,
}

impl LighterExchange {
    pub fn new() -> Self {
        let rest_client = LighterRestClient::new();
        Self {
            base: BaseExchange {
                exchange_type: ExchangeType::Lighter,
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
}

#[async_trait]
impl Exchange for LighterExchange {
    fn init_public_clients(
        mut self,
        connection_count: usize,
        adapter: Option<ChannelAdapter>,
    ) -> Self {
        let mut public_clients: Vec<LighterPublicClient> = vec![];
        self.base.connection_count = connection_count;
        for connection_id in 0..self.base.connection_count {
            let mut public_client = LighterPublicClient::new(connection_id);
            if let Some(ref adapter) = adapter {
                public_client.set_adapter(adapter.clone());
            }
            public_clients.push(public_client);
        }
        self.base.public_clients = Some(Arc::new(Mutex::new(public_clients)));
        self
    }

    async fn initialization(&mut self) -> Result<(), Error> {
        log_info!("Initializing Lighter connections...");
        self.base.initialization().await?;
        log_info!("Lighter connections initialized");
        Ok(())
    }

    async fn subscribe_market_data(&mut self, symbols: &[String]) -> Result<(), Error> {
        log_info!("Lighter subscribing to markets: {:?}", symbols);
        self.base.subscribe_market_data(symbols).await
    }
}

