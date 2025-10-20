use crate::error::Error;
use crate::log_warn;
use crate::public_client::traits::*;
use crate::types::*;
use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const OKX_REST_BASE_URL: &str = "https://www.okx.com/api/v5";

pub struct OkxRestClient {
    client: Client,
}

impl OkxRestClient {
    pub fn new() -> Self {
        let client = Client::new();
        Self { client }
    }
    // SPOT：币币
    // MARGIN：币币杠杆
    // SWAP：永续合约
    // FUTURES：交割合约
    // OPTION：期权
    async fn get_instruments(&self, inst_type: &str) -> Result<Vec<OkxTokenPair>, Error> {
        let response = self
            .client
            .get(format!("{}/public/instruments", OKX_REST_BASE_URL))
            .query(&[("instType", inst_type)])
            .send()
            .await
            .map_err(|e| Error::ConnectionFailed(e.to_string()))?;

        let response_data: OkxInstrumentsResponse = response
            .json()
            .await
            .map_err(|e| Error::MessageParsingFailed(e.to_string()))?;
        Ok(response_data.data)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OkxTokenPair {
    #[serde(rename = "instId")]
    pub inst_id: String,
    #[serde(rename = "expTime")]
    pub exp_time: String,
    #[serde(rename = "ctVal")] // 合约面值
    pub ct_val: String,
    #[serde(rename = "lotSz")]
    pub lot_sz: String,
    #[serde(rename = "minSz")]
    pub min_sz: String,
    #[serde(rename = "tickSz")]
    pub tick_sz: String,
    #[serde(rename = "baseCcy")]
    pub base_ccy: String,
    #[serde(rename = "quoteCcy")]
    pub quote_ccy: String,

    #[serde(rename = "maxMktSz")]
    pub max_mkt_sz: String,

    //  live：交易中
    // suspend：暂停中
    // preopen：预上线，交割和期权合约轮转生成到开始交易；部分交易产品上线前
    // test：测试中（测试产品，不可交易）
    #[serde(rename = "state")]
    pub state: String,
}

#[derive(Debug, Deserialize)]
struct OkxInstrumentsResponse {
    code: String,
    data: Vec<OkxTokenPair>,
    msg: String,
}

#[async_trait]
impl PublicRestClient for OkxRestClient {
    async fn get_all_spot_symbols(&self) -> Result<Vec<TokenPair>, Error> {
        let okx_pairs = self.get_instruments("SPOT").await?;
        let mut token_pairs = Vec::new();
        for p in okx_pairs {
            // Try to parse all required fields, skip this pair if any parsing fails
            let lot_sz = match p.lot_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse lot_sz '{}'",
                        p.inst_id,
                        p.lot_sz
                    );
                    continue;
                }
            };
            let ct_val = match p.ct_val.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse ct_val '{}'",
                        p.inst_id,
                        p.ct_val
                    );
                    continue;
                }
            };
            let min_sz = match p.min_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse min_sz '{}'",
                        p.inst_id,
                        p.min_sz
                    );
                    continue;
                }
            };
            let tick_sz = match p.tick_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse tick_sz '{}'",
                        p.inst_id,
                        p.tick_sz
                    );
                    continue;
                }
            };
            let max_mkt_sz = match p.max_mkt_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse max_mkt_sz '{}'",
                        p.inst_id,
                        p.max_mkt_sz
                    );
                    continue;
                }
            };
            let state = match p.state.as_str() {
                "live" => TokenState::Live,
                "suspend" => TokenState::Suspend,
                "preopen" => TokenState::Preopen,
                _ => {
                    log_warn!("Skipping pair {}: invalid state '{}'", p.inst_id, p.state);
                    continue;
                }
            };

            let exp_time = if p.exp_time.is_empty() || p.exp_time == "0" {
                None
            } else {
                Some(p.exp_time)
            };

            token_pairs.push(TokenPair {
                exchange: ExchangeType::OKX,
                inst_id: p.inst_id,
                state: state,
                exp_time: exp_time,
                lot_sz: lot_sz,
                lot_stp: lot_sz * ct_val,
                min_lot_sz: min_sz * ct_val,
                tick_sz: tick_sz * ct_val,
                max_mkt_sz: max_mkt_sz * ct_val,
                min_usd_sz: 0.0,
                quote: p.quote_ccy.clone(),
                symbol: p.base_ccy.clone(),
                base: p.base_ccy.clone(),
                funding_interval: 0,
                ct_val: ct_val,
                upper_funding_rate: None,
                lower_funding_rate: None,
            });
        }
        Ok(token_pairs)
    }

    async fn get_all_futures_pairs(&self) -> Result<Vec<TokenPair>, Error> {
        let okx_pairs = self.get_instruments("SWAP").await?;
        let mut token_pairs = Vec::new();
        for p in okx_pairs {
            // Try to parse symbol info, skip if failed
            let (base, quote) = match parse_symbol_quote_info(&p) {
                Ok(result) => result,
                Err(e) => {
                    log_warn!("Skipping pair {}: {}", p.inst_id, e);
                    continue;
                }
            };

            // Try to parse all required fields, skip this pair if any parsing fails
            let min_sz = match p.min_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse min_sz '{}'",
                        p.inst_id,
                        p.min_sz
                    );
                    continue;
                }
            };
            let lot_sz = match p.lot_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse lot_sz '{}'",
                        p.inst_id,
                        p.lot_sz
                    );
                    continue;
                }
            };
            let ct_val = match p.ct_val.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse ct_val '{}'",
                        p.inst_id,
                        p.ct_val
                    );
                    continue;
                }
            };
            let tick_sz = match p.tick_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse tick_sz '{}'",
                        p.inst_id,
                        p.tick_sz
                    );
                    continue;
                }
            };

            let max_mkt_sz = match p.max_mkt_sz.parse::<f64>() {
                Ok(val) => val,
                Err(_) => {
                    log_warn!(
                        "Skipping pair {}: failed to parse max_mkt_sz '{}'",
                        p.inst_id,
                        p.max_mkt_sz
                    );
                    continue;
                }
            };
            let min_lot_sz = min_sz * ct_val;
            let lot_stp = lot_sz * ct_val;
            let tick_sz = tick_sz * ct_val;
            let max_mkt_sz = max_mkt_sz * ct_val;
            let state = match p.state.as_str() {
                "live" => TokenState::Live,
                "suspend" => TokenState::Suspend,
                "preopen" => TokenState::Preopen,
                _ => {
                    log_warn!("Skipping pair {}: invalid state '{}'", p.inst_id, p.state);
                    continue;
                }
            };
            let exp_time = if p.exp_time.is_empty() || p.exp_time == "0" {
                None
            } else {
                Some(p.exp_time)
            };

            token_pairs.push(TokenPair {
                exchange: ExchangeType::OKX,
                inst_id: p.inst_id,
                state: state,
                exp_time: exp_time,
                lot_stp: lot_stp,
                lot_sz: lot_sz,
                min_lot_sz: min_lot_sz,
                tick_sz: tick_sz,
                min_usd_sz: 0.0,
                max_mkt_sz: max_mkt_sz,
                quote: quote.clone(),
                symbol: base.clone(),
                base: base.clone(),
                funding_interval: 0,
                ct_val: ct_val,
                upper_funding_rate: None,
                lower_funding_rate: None,
            });
        }
        Ok(token_pairs)
    }
}

fn parse_symbol_quote_info(symbol_info: &OkxTokenPair) -> Result<(String, String), String> {
    let symbol = symbol_info.inst_id.as_str();
    let split_symbol = symbol.split("-").collect::<Vec<&str>>();

    if split_symbol.len() >= 2 {
        let base = split_symbol[0].to_string();
        let quote = split_symbol[1].to_string();
        Ok((base, quote))
    } else {
        Err(format!("Invalid instrument ID format: {}", symbol))
    }
}
