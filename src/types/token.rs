use serde::{Deserialize, Serialize};
use crate::types::exchange::ExchangeType;
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TokenPair {
    pub exchange: ExchangeType,
    pub state: TokenState, // 交易状态
    pub exp_time: Option<String>, // 到期时间
    pub inst_id: String,
    pub base:String,
    pub symbol: String,
    pub quote: String,
    pub lot_sz: f64, // 最小合约张数
    pub lot_stp: f64,
    pub min_lot_sz: f64, // 最小交易量 , 是token 数，不是合约张数
    pub min_usd_sz: f64,
    pub tick_sz: f64,
    pub ct_val: f64, // contract value , 每张合约对应多少token数量
    pub max_mkt_sz: f64, // 最大市场交易量 size , 是token 数，不是合约张数
    pub funding_interval: i32, // bybit 的 funding interval 在instruments 接口里
    pub upper_funding_rate: Option<f64>,
    pub lower_funding_rate: Option<f64>,
}


#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum TokenState {
    Live,
    Suspend,
    Preopen,
    Test,
}