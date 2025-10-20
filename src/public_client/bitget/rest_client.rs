use crate::error::Error;
use crate::exchange_base::symbol_parser::get_base_symbol_and_multiplier;
use crate::log_warn;
use crate::public_client::traits::*;
use crate::types::*;
use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};

pub const Bitget_REST_BASE_URL: &str = "https://api.bitget.com";

pub struct BitgetRestClient {
    client: Client,
}

impl BitgetRestClient {
    pub fn new() -> Self {
        let client = Client::new();
        Self { client }
    }

    /// Get spot trading pairs
    async fn get_spot_symbols(&self) -> Result<Vec<BitgetSpotSymbol>, Error> {
        let response = self
            .client
            .get(format!(
                "{}/api/v2/spot/market/tickers",
                Bitget_REST_BASE_URL
            ))
            .send()
            .await
            .map_err(|e| Error::ConnectionFailed(e.to_string()))?;

        let response_data: BitgetSpotResponse = response
            .json()
            .await
            .map_err(|e| Error::MessageParsingFailed(e.to_string()))?;

        Ok(response_data.data)
    }

    /// Get futures contracts
    async fn get_futures_contracts(
        &self,
        product_type: &str,
    ) -> Result<Vec<BitgetContract>, Error> {
        let response = self
            .client
            .get(format!(
                "{}/api/v2/mix/market/contracts?productType={}",
                Bitget_REST_BASE_URL, product_type
            ))
            .send()
            .await
            .map_err(|e| Error::ConnectionFailed(e.to_string()))?;

        let response_data: BitgetContractsResponse = response
            .json()
            .await
            .map_err(|e| Error::MessageParsingFailed(e.to_string()))?;

        Ok(response_data.data)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BitgetContract {
    pub symbol: String,
    #[serde(rename = "baseCoin")]
    pub base_coin: String,
    #[serde(rename = "quoteCoin")]
    pub quote_coin: String,
    #[serde(rename = "buyLimitPriceRatio")]
    pub buy_limit_price_ratio: String,
    #[serde(rename = "sellLimitPriceRatio")]
    pub sell_limit_price_ratio: String,
    #[serde(rename = "feeRateUpRatio")]
    pub fee_rate_up_ratio: String,
    #[serde(rename = "makerFeeRate")]
    pub maker_fee_rate: String,
    #[serde(rename = "takerFeeRate")]
    pub taker_fee_rate: String,
    #[serde(rename = "openCostUpRatio")]
    pub open_cost_up_ratio: String,
    #[serde(rename = "supportMarginCoins")]
    pub support_margin_coins: Vec<String>,
    #[serde(rename = "minTradeNum")]
    pub min_trade_num: String,
    #[serde(rename = "priceEndStep")]
    pub price_end_step: String,
    #[serde(rename = "volumePlace")]
    pub volume_place: String,
    #[serde(rename = "pricePlace")]
    pub price_place: String,
    #[serde(rename = "sizeMultiplier")]
    pub size_multiplier: String,
    #[serde(rename = "symbolType")]
    pub symbol_type: String,
    #[serde(rename = "minTradeUSDT")]
    pub min_trade_usdt: String,
    #[serde(rename = "maxSymbolOrderNum")]
    pub max_symbol_order_num: String,
    #[serde(rename = "maxProductOrderNum")]
    pub max_product_order_num: String,
    #[serde(rename = "maxPositionNum")]
    pub max_position_num: String,
    #[serde(rename = "symbolStatus")]
    pub symbol_status: String,
    #[serde(rename = "offTime")]
    pub off_time: String,
    #[serde(rename = "limitOpenTime")]
    pub limit_open_time: String,
    #[serde(rename = "deliveryTime")]
    pub delivery_time: String,
    #[serde(rename = "deliveryStartTime")]
    pub delivery_start_time: String,
    #[serde(rename = "launchTime")]
    pub launch_time: String,
    #[serde(rename = "fundInterval")]
    pub fund_interval: String,
    #[serde(rename = "minLever")]
    pub min_lever: String,
    #[serde(rename = "maxLever")]
    pub max_lever: String,
    #[serde(rename = "posLimit")]
    pub pos_limit: String,
    #[serde(rename = "maintainTime")]
    pub maintain_time: String,
    #[serde(rename = "maxMarketOrderQty")]
    pub max_market_order_qty: String,
    #[serde(rename = "maxOrderQty")]
    pub max_order_qty: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BitgetSpotSymbol {
    pub symbol: String,
    #[serde(rename = "baseCoin")]
    pub base_coin: String,
    #[serde(rename = "quoteCoin")]
    pub quote_coin: String,
    #[serde(rename = "minTradeAmount")]
    pub min_trade_amount: String,
    #[serde(rename = "maxTradeAmount")]
    pub max_trade_amount: String,
    #[serde(rename = "takerFeeRate")]
    pub taker_fee_rate: String,
    #[serde(rename = "makerFeeRate")]
    pub maker_fee_rate: String,
    #[serde(rename = "priceScale")]
    pub price_scale: String,
    #[serde(rename = "quantityScale")]
    pub quantity_scale: String,
    #[serde(rename = "minTradeUSDT")]
    pub min_trade_usdt: String,
    pub status: String,
}

#[derive(Debug, Deserialize)]
struct BitgetContractsResponse {
    code: String,
    msg: String,
    #[serde(rename = "requestTime")]
    request_time: i64,
    data: Vec<BitgetContract>,
}

#[derive(Debug, Deserialize)]
struct BitgetSpotResponse {
    code: String,
    msg: String,
    #[serde(rename = "requestTime")]
    request_time: i64,
    data: Vec<BitgetSpotSymbol>,
}

#[async_trait]
impl PublicRestClient for BitgetRestClient {
    async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error> {
        let Bitget_symbols = self.get_spot_symbols().await?;

        Ok(Bitget_symbols
            .into_iter()
            .filter_map(|s| {
                let inst_id = s.symbol.clone();
                let (base_symbol, _) = get_base_symbol_and_multiplier(&inst_id);

                // Calculate tick size from price scale
                let price_scale = s.price_scale.parse::<i32>().unwrap_or(8);
                let tick_sz = 10_f64.powi(-price_scale);

                // Calculate quantity step from quantity scale
                let quantity_scale = s.quantity_scale.parse::<i32>().unwrap_or(6);
                let qty_step = 10_f64.powi(-quantity_scale);
                let state = match s.status.as_str() {
                    "normal" => TokenState::Live,
                    _ => {
                        log_warn!("Skipping pair {}: invalid state '{}'", s.symbol, s.status);
                        return None;
                    }
                };
                let max_mkt_sz = match s.max_trade_amount.parse::<f64>() {
                    Ok(val) => val,
                    Err(_) => {
                        log_warn!("Skipping pair {}: failed to parse max_trade_amount '{}'", s.symbol, s.max_trade_amount);
                        return None;
                    }
                };
                Some(TokenPair {
                    exchange: ExchangeType::Bitget,
                    inst_id: s.symbol,
                    base: s.base_coin.clone(),
                    state: state,
                    exp_time: None,
                    lot_stp: qty_step,
                    lot_sz: qty_step,
                    min_lot_sz: s.min_trade_amount.parse::<f64>().unwrap_or(0.0),
                    tick_sz,
                    max_mkt_sz: max_mkt_sz,
                    min_usd_sz: s.min_trade_usdt.parse::<f64>().unwrap_or(0.0),
                    quote: s.quote_coin,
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
        let Bitget_contracts = self.get_futures_contracts("usdt-futures").await?;

        Ok(Bitget_contracts
            .into_iter()
            .filter_map(|c| {
                let inst_id = c.symbol.clone();
                let (base_symbol, _) = get_base_symbol_and_multiplier(&inst_id);

                // Calculate tick size from price place (decimal places)
                let price_place = c.price_place.parse::<i32>().unwrap_or(1);
                let tick_sz = 10_f64.powi(-price_place);

                // Calculate quantity step from volume place (decimal places)
                let volume_place = c.volume_place.parse::<i32>().unwrap_or(2);
                let qty_step = 10_f64.powi(-volume_place);

                let funding_interval_hours = c.fund_interval.parse::<i32>().unwrap_or(8);
                let state = match c.symbol_status.as_str() {
                    "normal" => TokenState::Live,
                    _ => {
                        log_warn!(
                            "Skipping pair {}: invalid state '{}'",
                            c.symbol,
                            c.symbol_status
                        );
                        return None;
                    }
                };
                let max_mkt_sz = match c.max_market_order_qty.parse::<f64>() {
                    Ok(val) => val,
                    Err(_) => {
                        log_warn!("Skipping pair {}: failed to parse max_market_order_qty '{}'", c.symbol, c.max_market_order_qty);
                        return None;
                    }
                };
                Some(TokenPair {
                    exchange: ExchangeType::Bitget,
                    inst_id: c.symbol,
                    base: c.base_coin.clone(),
                    state: state,
                    exp_time: None,
                    lot_sz: qty_step,
                    lot_stp: qty_step,
                    min_lot_sz: c.min_trade_num.parse::<f64>().unwrap_or(0.0),
                    tick_sz,
                    max_mkt_sz: max_mkt_sz,
                    min_usd_sz: c.min_trade_usdt.parse::<f64>().unwrap_or(0.0),
                    quote: c.quote_coin,
                    symbol: base_symbol.to_string(),
                    funding_interval: funding_interval_hours,
                    ct_val: c.size_multiplier.parse::<f64>().unwrap_or(1.0),
                    upper_funding_rate: None,
                    lower_funding_rate: None,
                })
            })
            .collect())
    }
}
