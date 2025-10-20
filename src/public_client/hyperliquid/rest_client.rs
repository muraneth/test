use crate::error::Error;
use crate::public_client::traits::PublicRestClient;
use crate::types::token::TokenPair;
use crate::types::exchange::ExchangeType;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

const HYPERLIQUID_API_URL: &str = "https://api.hyperliquid.xyz/info";

pub struct HyperliquidRestClient {
    client: reqwest::Client,
}

#[derive(Debug, Deserialize)]
struct HyperliquidMetaResponse {
    universe: Vec<HyperliquidAsset>,
}

#[derive(Debug, Deserialize)]
struct HyperliquidAsset {
    name: String,
    #[serde(rename = "szDecimals")]
    sz_decimals: u32,
}

impl HyperliquidRestClient {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }

    async fn get_all_assets(&self) -> Result<Vec<HyperliquidAsset>, Error> {
        let request_body = serde_json::json!({
            "type": "meta"
        });

        let response = self
            .client
            .post(HYPERLIQUID_API_URL)
            .json(&request_body)
            .send()
            .await
            .map_err(|e| Error::ConnectionFailed(e.to_string()))?;

        let response_data: HyperliquidMetaResponse = response
            .json()
            .await
            .map_err(|e| Error::MessageParsingFailed(e.to_string()))?;

        Ok(response_data.universe)
    }
}

#[async_trait]
impl PublicRestClient for HyperliquidRestClient {
    async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error> {
        // Hyperliquid doesn't have traditional spot markets
        // Return empty or handle differently
        Ok(vec![])
    }

    async fn get_all_futures_pairs(&self) -> Result<Vec<TokenPair>, Error> {
        let assets = self.get_all_assets().await?;

        let pairs = assets
            .into_iter()
            .map(|asset| TokenPair {
                exchange: ExchangeType::Hyperliquid,
                state: crate::types::token::TokenState::Live,
                exp_time: None,
                inst_id: asset.name.clone(),
                base: asset.name.clone(),
                symbol: asset.name.clone(),
                quote: "USD".to_string(),
                lot_sz: 10.0_f64.powi(-(asset.sz_decimals as i32)),
                lot_stp: 0.0,
                min_lot_sz: 0.0,
                min_usd_sz: 0.0,
                tick_sz: 0.0,
                ct_val: 1.0,
                max_mkt_sz: 0.0,
                funding_interval: 3600,
                upper_funding_rate: None,
                lower_funding_rate: None,
            })
            .collect();

        Ok(pairs)
    }
}

