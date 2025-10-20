use crate::error::Error;
use crate::exchange_base::symbol_parser::get_base_symbol_and_multiplier;
use crate::log_warn;
use crate::public_client::traits::*;
use crate::types::*;
use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};
pub const BYBIT_REST_BASE_URL: &str = "https://api.bybit.com";

pub struct BybitRestClient {
    client: Client,
}

impl BybitRestClient {
    pub fn new() -> Self {
        let client = Client::new();
        Self { client }
    }

    /// Common method to fetch instrument information for different categories
    pub async fn get_instruments_info(&self, category: &str) -> Result<Vec<BybitTokenPair>, Error> {
        let response = self
            .client
            .get(format!(
                "{}/v5/market/instruments-info?category={}&limit=1000",
                BYBIT_REST_BASE_URL, category
            ))
            .send()
            .await
            .map_err(|e| Error::ConnectionFailed(e.to_string()))?;

        let response_data: BybitInstrumentsResponse = response
            .json()
            .await
            .map_err(|e| Error::MessageParsingFailed(e.to_string()))?;

        Ok(response_data.result.list)
    }

    pub async fn get_tokens_info(&self) -> Result<Vec<TokenPair>, Error> {
        let futures_pairs = self.get_all_futures_pairs().await?;

        Ok(futures_pairs)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BybitTokenPair {
    #[serde(rename = "symbol")]
    pub inst_id: String,
    #[serde(rename = "contractType")]
    pub contract_type: String,
    pub status: String,
    #[serde(rename = "baseCoin")]
    pub base_coin: String,
    #[serde(rename = "quoteCoin")]
    pub quote_coin: String,
    #[serde(rename = "launchTime")]
    pub launch_time: String,
    #[serde(rename = "deliveryTime")]
    pub delivery_time: String,
    #[serde(rename = "deliveryFeeRate")]
    pub delivery_fee_rate: String,
    #[serde(rename = "priceScale")]
    pub price_scale: String,
    #[serde(rename = "leverageFilter")]
    pub leverage_filter: LeverageFilter,
    #[serde(rename = "priceFilter")]
    pub price_filter: PriceFilter,
    #[serde(rename = "lotSizeFilter")]
    pub lot_size_filter: LotSizeFilter,
    #[serde(rename = "unifiedMarginTrade")]
    pub unified_margin_trade: bool,
    #[serde(rename = "fundingInterval")]
    pub funding_interval: i32,
    #[serde(rename = "settleCoin")]
    pub settle_coin: String,
    #[serde(rename = "copyTrading")]
    pub copy_trading: String,
    #[serde(rename = "upperFundingRate")]
    pub upper_funding_rate: String,
    #[serde(rename = "lowerFundingRate")]
    pub lower_funding_rate: String,
    #[serde(rename = "isPreListing")]
    pub is_pre_listing: bool,
    #[serde(rename = "preListingInfo")]
    pub pre_listing_info: Option<serde_json::Value>,
    #[serde(rename = "riskParameters")]
    pub risk_parameters: RiskParameters,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeverageFilter {
    #[serde(rename = "minLeverage")]
    pub min_leverage: String,
    #[serde(rename = "maxLeverage")]
    pub max_leverage: String,
    #[serde(rename = "leverageStep")]
    pub leverage_step: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceFilter {
    #[serde(rename = "minPrice")]
    pub min_price: String,
    #[serde(rename = "maxPrice")]
    pub max_price: String,
    #[serde(rename = "tickSize")]
    pub tick_size: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LotSizeFilter {
    #[serde(rename = "maxOrderQty")]
    pub max_order_qty: String,
    #[serde(rename = "minOrderQty")]
    pub min_order_qty: String,
    #[serde(rename = "qtyStep")]
    pub qty_step: String,
    #[serde(rename = "postOnlyMaxOrderQty")]
    pub post_only_max_order_qty: String,
    #[serde(rename = "maxMktOrderQty")]
    pub max_mkt_order_qty: String,
    #[serde(rename = "minNotionalValue")]
    pub min_notional_value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskParameters {
    #[serde(rename = "priceLimitRatioX")]
    pub price_limit_ratio_x: String,
    #[serde(rename = "priceLimitRatioY")]
    pub price_limit_ratio_y: String,
}

#[derive(Debug, Deserialize)]
struct BybitInstrumentsResponse {
    #[serde(rename = "retCode")]
    ret_code: i32,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: BybitResult,
    #[serde(rename = "retExtInfo")]
    ret_ext_info: serde_json::Value,
    time: i64,
}

#[derive(Debug, Deserialize)]
struct BybitResult {
    category: String,
    list: Vec<BybitTokenPair>,
    #[serde(rename = "nextPageCursor")]
    next_page_cursor: String,
}

#[async_trait]
impl PublicRestClient for BybitRestClient {
    async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error> {
        let bybit_pairs = self.get_instruments_info("spot").await?;

        Ok(bybit_pairs
            .into_iter()
            .filter_map(|p| {
                let inst_id = p.inst_id.clone();
                let (base_symbol, _) = get_base_symbol_and_multiplier(&inst_id);
                let state = match p.status.as_str() {
                    "Trading" => TokenState::Live,
                    _ => {
                        log_warn!("Skipping pair {}: invalid state '{}'", p.inst_id, p.status);
                        return None;
                    }
                };
                let exp_time = if p.delivery_time.is_empty() || p.delivery_time == "0" {
                    None
                } else {
                    Some(p.delivery_time)
                };
                Some(TokenPair {
                    exchange: ExchangeType::Bybit,
                    inst_id: p.inst_id,
                    base: p.base_coin.clone(),
                    state: state,
                    exp_time: exp_time,
                    lot_sz: p.lot_size_filter.qty_step.parse::<f64>().unwrap(),
                    lot_stp: p.lot_size_filter.qty_step.parse::<f64>().unwrap(),
                    min_lot_sz: p.lot_size_filter.min_order_qty.parse::<f64>().unwrap(),
                    tick_sz: p.price_filter.tick_size.parse::<f64>().unwrap(),
                    min_usd_sz: p.lot_size_filter.min_notional_value.parse::<f64>().unwrap(),
                    max_mkt_sz: p.lot_size_filter.max_mkt_order_qty.parse::<f64>().unwrap(),
                    quote: p.quote_coin,
                    symbol: base_symbol.to_string(),
                    funding_interval: 0,
                    ct_val: 1.0,
                    upper_funding_rate: None,
                    lower_funding_rate: None,
                })
            })
            .collect())
    }

    async fn get_all_futures_pairs(&self) -> Result<Vec<TokenPair>, Error> {
        let bybit_pairs = self.get_instruments_info("linear").await?;

        Ok(bybit_pairs
            .into_iter()
            .filter_map(|p| {
                let inst_id = p.inst_id.clone();
                let (base_symbol, _) = get_base_symbol_and_multiplier(&inst_id);
                let upper_funding_rate = p.upper_funding_rate.parse::<f64>().ok();
                let lower_funding_rate = p.lower_funding_rate.parse::<f64>().ok();
                let state = match p.status.as_str() {
                    "Trading" => TokenState::Live,
                    _ => {
                        log_warn!("Skipping pair {}: invalid state '{}'", p.inst_id, p.status);
                        return None;
                    }
                };
                let exp_time = if p.delivery_time.is_empty() || p.delivery_time == "0" {
                    None
                } else {
                    Some(p.delivery_time)
                };
                Some(TokenPair {
                    exchange: ExchangeType::Bybit,
                    inst_id: p.inst_id,
                    base: p.base_coin.clone(),
                    state: state,
                    exp_time: exp_time,
                    lot_sz: p.lot_size_filter.qty_step.parse::<f64>().unwrap(),
                    lot_stp: p.lot_size_filter.qty_step.parse::<f64>().unwrap(),
                    min_lot_sz: p.lot_size_filter.min_order_qty.parse::<f64>().unwrap(),
                    tick_sz: p.price_filter.tick_size.parse::<f64>().unwrap(),
                    min_usd_sz: p.lot_size_filter.min_notional_value.parse::<f64>().unwrap(),
                    max_mkt_sz: p.lot_size_filter.max_mkt_order_qty.parse::<f64>().unwrap(),
                    quote: p.quote_coin,
                    symbol: base_symbol.to_string(),
                    funding_interval: p.funding_interval / 60,
                    ct_val: 1.0,
                    upper_funding_rate: upper_funding_rate,
                    lower_funding_rate: lower_funding_rate,
                })
            })
            .collect())
    }
}
