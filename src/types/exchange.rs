use serde::{Deserialize, Serialize};

/// Supported cryptocurrency exchanges
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ExchangeType {
    Bybit,
    OKX,
    Bitget,
    Binance,
    Hyperliquid,
    Lighter,
}

impl std::fmt::Display for ExchangeType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExchangeType::Bybit => write!(f, "Bybit"),
            ExchangeType::OKX => write!(f, "OKX"),
            ExchangeType::Bitget => write!(f, "Bitget"),
            ExchangeType::Binance => write!(f, "Binance"),
            ExchangeType::Hyperliquid => write!(f, "Hyperliquid"),
            ExchangeType::Lighter => write!(f, "Lighter"),
        }
    }
}

