use crate::error::Error;
use crate::public_client::traits::PublicRestClient;
use crate::types::token::TokenPair;
use crate::types::exchange::ExchangeType;
use async_trait::async_trait;

pub struct LighterRestClient {
    client: reqwest::Client,
}

impl LighterRestClient {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }
}

#[async_trait]
impl PublicRestClient for LighterRestClient {
    async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error> {
        // Lighter doesn't have traditional spot markets
        Ok(vec![])
    }

    async fn get_all_futures_pairs(&self) -> Result<Vec<TokenPair>, Error> {
        // TODO: Implement fetching available markets from Lighter API
        // For now, return empty - users will need to know market indices
        Ok(vec![])
    }
}

